"""Types-only base of the :class:`~quantilica.analytics.lake.LakeWriter` mixins.

The mixins (``lake_publicacao``, ``lake_origens``, ``lake_escrita_duckdb``,
``lake_escrita_polars`` and ``lake_grupo``) use the state that ``LakeWriter``
sets in ``__init__`` and call methods that another mixin defines. This class
declares both for the type checker, so a typo in ``self.x`` is an error instead
of being hidden by a file-wide pragma. It adds nothing at run time: the
attributes are annotations without a value and the method sketches exist only
under ``TYPE_CHECKING``, so no class attribute appears in ``vars(LakeWriter)``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import threading
    from collections.abc import Collection, Mapping
    from pathlib import Path

    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics.lake_duckdb import _DuckSession
    from quantilica.analytics.lake_modelo import LakeWriteResult
    from quantilica.analytics.lake_origens import _DirListing
    from quantilica.analytics.lake_particoes import _PartitionClash
    from quantilica.analytics.lake_rodape import _OriginRecord
    from quantilica.analytics.schema import DataContract


class _EstadoDoEscritor:
    dataset_dir: Path
    descriptor: DatasetDescriptor
    force: bool
    max_part_bytes: int | None
    converter_revision: int | None
    if_converter_older: bool
    _origin_files: dict[str, tuple[tuple[int, int], list[tuple[str, _OriginRecord]]]]
    _origin_dirs: dict[str, _DirListing]
    _origin_dirty: set[str]
    _origin_unlisted: set[str]
    _origin_by_name: dict[str, dict[str, _OriginRecord]]
    _duck_session: _DuckSession | None
    _duck_depth: int
    _duck_guard: threading.Lock

    if TYPE_CHECKING:
        # Defined by ``LakeWriter``.
        @property
        def _min_revision(self) -> int | None: ...
        def _duck(self, temp_dir: Path) -> Any: ...

        # Defined by ``_PublicacaoMixin``.
        def _partition_types(
            self, partitions: Mapping[str, Any] | None
        ) -> dict[str, str]: ...
        def _target(self, partitions: dict[str, Any]) -> Path: ...
        def _staging_dir(self) -> Path: ...
        def _cleanup_staging(self, staging: Path) -> None: ...
        def _move(self, tmp: Path, final: Path) -> None: ...
        def _skip_if_current(
            self,
            target: Path,
            key: str,
            src: Path | None,
            digest: str,
            contract: DataContract | None,
            origin_outputs: Collection[str] | None = None,
        ) -> LakeWriteResult | None: ...
        def _metadata(
            self,
            key: str,
            src: Path | None,
            digest: str | None,
            contract: DataContract | None,
            converter: str,
            origin_outputs: Collection[str] | None = None,
        ) -> dict[str, str]: ...
        def _publish(
            self, target: Path, key: str, staged: list[Path]
        ) -> list[Path]: ...
        def _save_descriptor(
            self,
            partitions: dict[str, Any],
            contract: DataContract | None,
            converter: str,
        ) -> None: ...

        # Defined by ``_OrigensMixin``.
        def _forget_origins(self, directory: Path) -> None: ...
        def _declared(
            self,
            origin_outputs: Collection[str] | None,
            partitions: Mapping[str, Any],
            key: str,
        ) -> tuple[str, ...] | None: ...

        # Defined by ``_EscritaPolarsMixin``.
        def _columns(
            self,
            conn: Any,
            read: str,
            header: bool,
            names: tuple[str, ...],
            rename: dict[str, str],
            required: tuple[str, ...],
        ) -> list[tuple[str, str]]: ...
        def _select_list(
            self,
            columns: list[tuple[str, str]],
            contract: DataContract | None,
            partition_keys: set[str] | None = None,
            decimal_comma: bool = True,
        ) -> str: ...
        def _typed_select(
            self,
            conn: Any,
            read: str,
            header: bool,
            names: tuple[str, ...],
            contract: DataContract,
            partitions: dict[str, Any],
            partition_keys: set[str],
            key: str,
        ) -> tuple[
            str, dict[str, int], dict[str, Any], list[str], list[_PartitionClash]
        ]: ...
        def _count_cast_nulls(
            self,
            conn: Any,
            read: str,
            columns: list[tuple[str, str]],
            contract: DataContract,
            partition_keys: set[str] | None = None,
            decimal_comma: bool = True,
        ) -> dict[str, int]: ...
        def _try_wide_csv_polars(  # noqa: PLR0913
            self,
            files: list[Path],
            src: Path,
            target: Path,
            key: str,
            digest: str,
            staging: Path,
            *,
            partitions: dict[str, Any],
            separator: str,
            encoding: str,
            header: bool,
            rename: dict[str, str],
            required: tuple[str, ...],
            contract: DataContract | None,
            converter: str,
            quote: str | None,
            escape: str | None,
            parallel: bool,
            skip: int,
            origin_outputs: Collection[str] | None,
        ) -> LakeWriteResult | None: ...
