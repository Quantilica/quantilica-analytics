"""The :class:`LakeWriter` class (state, session and the mixins that hold its
write paths)."""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Iterator
from contextlib import AbstractContextManager
from dataclasses import replace
from pathlib import Path
from typing import Any

from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics.lake_duckdb import _connect, _DuckSession
from quantilica.analytics.lake_escrita_duckdb import _EscritaDuckdbMixin
from quantilica.analytics.lake_escrita_polars import _EscritaPolarsMixin
from quantilica.analytics.lake_grupo import _GrupoMixin
from quantilica.analytics.lake_modelo import IF_CONVERTER_OLDER_ENV, _env_flag
from quantilica.analytics.lake_origens import _DirListing, _OrigensMixin
from quantilica.analytics.lake_publicacao import _PublicacaoMixin
from quantilica.analytics.lake_rodape import _OriginRecord
from quantilica.analytics.lake_scratch import configure_scratch

# --- writer ------------------------------------------------------------------------


class LakeWriter(
    _PublicacaoMixin,
    _OrigensMixin,
    _EscritaDuckdbMixin,
    _EscritaPolarsMixin,
    _GrupoMixin,
):
    """Write raw files into one dataset of the lake.

    Every write is idempotent per ``file_key`` (same ``sha256``, layout version
    and contract version is skipped unless ``force``), holds the dataset lock,
    publishes with ``os.replace`` and keeps ``_dataset.json`` up to date.

    Publishing a multi-part output replaces the parts one at a time, highest
    number first, and only then deletes the leftovers of a previous, larger
    split. A crash in between leaves a set that :func:`origin_matches` rejects,
    so the next run reconverts. The lake is not transactional across files:
    a concurrent reader may briefly see old and new parts together.

    Args:
        dataset_dir: ``<lake>/<source_id>/<dataset_id>``.
        descriptor: Descriptor to maintain in ``_dataset.json``. The writer
            works on a copy. Empty ``partition_keys`` are adopted from the
            first write.
        force: Reconvert even when the origin is already in the lake.
        max_part_bytes: Split the output into ``-NNN`` parts of about this
            size. ``None`` writes a single file.
        converter_revision: A comparable revision of what the converter writes
            (a non-negative integer the converter raises when its output
            changes: a layout, a column rule). Recorded in every Parquet it
            writes (``quantilica.converter_revision``, or ``converter_revision``
            in a grouped member's entry); a file written without it counts as
            revision 0. ``None`` records nothing. It changes no decision by
            itself.
        if_converter_older: Opt-in. When true, a raw file whose output was
            recorded with a revision lower than ``converter_revision`` is
            reconverted even though its digest, layout and contract match: the
            skip tests (:meth:`is_current` and the other ``is_current_*``,
            :meth:`origin_recorded`, :meth:`origin_complete`, the writes) treat
            it as stale. A higher or equal recorded revision is current. Without
            ``converter_revision`` (or with 0) nothing can be older, so it does
            nothing. ``None`` (the default) reads the environment variable
            ``QUANTILICA_IF_CONVERTER_OLDER`` (``1``/``true``/``yes``/``on``),
            which is how ``lake build`` and a converter's
            ``convert --if-converter-older`` reach a writer the fetcher creates;
            ``False`` ignores the variable.
            With neither set the behavior is the same as before the option
            existed. The tag passed as ``converter=`` is compared, as before,
            only where a caller asks (:meth:`origin_complete`).
    """

    def __init__(
        self,
        dataset_dir: Path,
        descriptor: DatasetDescriptor,
        *,
        force: bool = False,
        max_part_bytes: int | None = None,
        converter_revision: int | None = None,
        if_converter_older: bool | None = None,
    ) -> None:
        if descriptor.partition_source != "file":
            raise NotImplementedError(
                "partition_source='rows' is not supported by LakeWriter yet."
            )
        if max_part_bytes is not None and max_part_bytes <= 0:
            raise ValueError("max_part_bytes must be positive.")
        if converter_revision is not None and (
            isinstance(converter_revision, bool)
            or not isinstance(converter_revision, int)
            or converter_revision < 0
        ):
            raise ValueError("converter_revision must be a non-negative integer.")
        self.dataset_dir = Path(dataset_dir)
        self.descriptor = replace(
            descriptor,
            partition_keys=list(descriptor.partition_keys),
            partition_types=dict(descriptor.partition_types),
        )
        self.force = force
        self.max_part_bytes = max_part_bytes
        self.converter_revision = converter_revision
        self.if_converter_older = (
            _env_flag(IF_CONVERTER_OLDER_ENV)
            if if_converter_older is None
            else if_converter_older
        )
        # Footer index (see ``_sync_origins``): what each Parquet's footer says,
        # keyed by path with the (size, mtime_ns) it was read at; the directory
        # listings that tell when to look again; and ``{origin name: {path:
        # record}}`` kept in step with both.
        self._origin_files: dict[
            str, tuple[tuple[int, int], list[tuple[str, _OriginRecord]]]
        ] = {}
        self._origin_dirs: dict[str, _DirListing] = {}
        self._origin_dirty: set[str] = set()
        # Directories that exist but could not be listed at the last sync.
        self._origin_unlisted: set[str] = set()
        self._origin_by_name: dict[str, dict[str, _OriginRecord]] = {}
        # The shared DuckDB connection of ``session()``, and how many ``with``
        # blocks hold it (they nest).
        self._duck_session: _DuckSession | None = None
        self._duck_depth = 0
        self._duck_guard = threading.Lock()
        configure_scratch()

    # -- public API --

    @contextlib.contextmanager
    def session(self) -> Iterator[LakeWriter]:
        """Share one DuckDB connection among the writes made inside the block.

        Every call that uses DuckDB (:meth:`write_group`, :meth:`write_member`,
        :meth:`write_duckdb`) opens a connection of its own, which costs 10 to
        35 ms: about 40% of the time of a small group, and a conversion with a
        hundred groups pays it a hundred times. Inside ``with writer.session():``
        the connection is opened once, at the first call, and closed when the
        block ends::

            with writer.session():
                for key, members in groups:
                    writer.write_group(key, members, partitions=...)

        Nothing else changes: each call still stages its Parquet, publishes it
        with a flush and a rename under the dataset lock, and sees DuckDB as if
        it were new (its own tables and views, the temporary directory and the
        environment limits ``QUANTILICA_DUCKDB_MEMORY`` and
        ``QUANTILICA_DUCKDB_THREADS`` read again on every call). A call that
        raises discards the connection and the next one opens another. Calls
        outside a ``session()`` keep opening one connection each. Blocks nest
        (the inner one reuses the outer connection), calls from several
        threads take turns, and a forked child does not use the parent's
        connection.

        The connection keeps DuckDB's buffer pool between calls, up to the
        memory limit, so end the session when the conversion ends instead of
        keeping it open while idle. A :class:`DuckSource` must not change DuckDB
        settings (``SET``) while a session is open: they would outlive the call.
        """
        with self._duck_guard:
            if self._duck_session is None:
                self._duck_session = _DuckSession()
            self._duck_depth += 1
            session = self._duck_session
        try:
            yield self
        finally:
            with self._duck_guard:
                self._duck_depth -= 1
                last = self._duck_depth == 0
                if last:
                    self._duck_session = None
            if last:
                session.close()

    @property
    def _min_revision(self) -> int | None:
        """The lowest recorded ``converter_revision`` that is still current:
        ``None`` unless ``if_converter_older`` is on and a revision above 0 is
        declared (nothing can be older than revision 0)."""
        if self.if_converter_older and self.converter_revision:
            return self.converter_revision
        return None

    def _duck(self, temp_dir: Path) -> AbstractContextManager[Any]:
        """A DuckDB connection for one call: the session's, or a new one.

        With a session open (in this process) the call gets a cursor of the
        shared connection; otherwise it opens a connection and closes it at the
        end, as before ``session()`` existed.
        """
        session = self._duck_session
        if session is not None and session.usable():
            return session.use(temp_dir)
        return self._own_connection(temp_dir)

    @staticmethod
    @contextlib.contextmanager
    def _own_connection(temp_dir: Path) -> Iterator[Any]:
        conn = _connect(temp_dir)
        try:
            yield conn
        finally:
            conn.close()
