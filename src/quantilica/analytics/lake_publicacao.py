"""Staging and publication steps shared by every write path of
:class:`~quantilica.analytics.lake.LakeWriter`."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import os
import shutil
import tempfile
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantilica.core.lake import DESCRIPTOR_FILENAME, partition_dir
from quantilica.core.manifests import read_manifest_sidecar

from quantilica.analytics.lake_estado import _EstadoDoEscritor
from quantilica.analytics.lake_fs import (
    _copy_to,
    _durable_replace,
    _rmdir_if_empty_tmp,
    _same_volume,
)
from quantilica.analytics.lake_modelo import (
    META_CONTRACT_ID,
    META_CONTRACT_SHA256,
    META_CONTRACT_VERSION,
    META_CONVERTED_AT,
    META_CONVERTER_REVISION,
    META_FILE_KEY,
    META_LAYOUT,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    META_SCHEMA_VERSION,
    SCHEMA_VERSION,
    TMP_DIRNAME,
    LakeError,
    LakeWriteResult,
    __version__,
    _declared_types,
)
from quantilica.analytics.lake_rodape import (
    _footer,
    _normalize_outputs,
    _part_files,
    origin_matches,
)
from quantilica.analytics.lake_scratch import (
    LAKE_SCRATCH_ENV,
    STAGE_PREFIX,
    _make_scratch_dir,
)
from quantilica.analytics.schema import DataContract
from quantilica.analytics.writer import manifest_to_metadata


class _PublicacaoMixin(_EstadoDoEscritor):
    """Target, staging, metadata and publication shared by the write paths."""

    # -- shared plumbing --

    def _partition_types(self, partitions: Mapping[str, Any] | None) -> dict[str, str]:
        """Declared type of every partition key of a write (``varchar`` if none)."""
        keys = [*self.descriptor.partition_keys]
        keys += [k for k in partitions or () if k not in keys]
        return {k: self.descriptor.partition_types.get(k, "varchar") for k in keys}

    def _target(self, partitions: dict[str, Any]) -> Path:
        """Partition directory for the write; validates keys against the descriptor."""
        keys = list(partitions)
        declared = self.descriptor.partition_keys
        if declared and keys != declared:
            raise LakeError(
                f"Partitions {keys} do not match the dataset's keys {declared}."
            )
        return partition_dir(self.dataset_dir, partitions)

    def _staging_dir(self) -> Path:
        """Work directory of one write: the Parquet is staged here, then moved.

        Under ``QUANTILICA_LAKE_SCRATCH`` when set (``lake build --scratch``
        passes it to the converter processes), so the temporary Parquet stays
        off the lake's volume and only the finished file is moved there (see
        :func:`_durable_replace`). Otherwise ``<dataset>/.tmp``.
        """
        scratch = os.environ.get(LAKE_SCRATCH_ENV)
        if scratch:
            return _make_scratch_dir(Path(scratch), STAGE_PREFIX)
        base = self.dataset_dir / TMP_DIRNAME
        base.mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(dir=base))

    def _cleanup_staging(self, staging: Path) -> None:
        shutil.rmtree(staging, ignore_errors=True)
        if staging.parent == self.dataset_dir / TMP_DIRNAME:
            try:
                staging.parent.rmdir()  # only when no other writer left anything
            except OSError:
                pass

    def _move(self, tmp: Path, final: Path) -> None:
        """Publish a staged file (see :func:`_durable_replace`)."""
        self._forget_origins(final.parent)
        _durable_replace(tmp, final, self.dataset_dir / TMP_DIRNAME)

    def _skip_if_current(
        self,
        target: Path,
        key: str,
        src: Path | None,
        digest: str,
        contract: DataContract | None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult | None:
        if self.force:
            return None
        version = contract.version if contract is not None else None
        if origin_matches(
            target,
            key,
            digest,
            layout_version=self.descriptor.layout_version,
            contract_version=version,
            origin_outputs=origin_outputs,
            min_converter_revision=self._min_revision,
            contract=contract,
        ):
            return LakeWriteResult(src, _part_files(target, key), "skipped")
        return None

    def _metadata(
        self,
        key: str,
        src: Path | None,
        digest: str | None,
        contract: DataContract | None,
        converter: str,
        origin_outputs: Collection[str] | None = None,
    ) -> dict[str, str]:
        manifest = read_manifest_sidecar(src) if src is not None else None
        meta = manifest_to_metadata(manifest)
        meta.update(
            {
                "quantilica.source_id": self.descriptor.source_id,
                "quantilica.dataset_id": self.descriptor.dataset_id,
                META_LAYOUT: str(self.descriptor.layout_version),
                META_FILE_KEY: key,
                "quantilica.converter": converter,
                "quantilica.writer": f"quantilica-analytics/{__version__}",
                META_CONVERTED_AT: datetime.now(UTC).isoformat(timespec="seconds"),
            }
        )
        if self.converter_revision is not None:
            meta[META_CONVERTER_REVISION] = str(self.converter_revision)
        if src is not None:
            meta["quantilica.origin_file"] = src.name
        if digest is not None:
            meta[META_ORIGIN_SHA] = digest  # the file's own hash beats the manifest's
        if contract is not None:
            meta[META_CONTRACT_ID] = contract.dataset_id
            meta[META_CONTRACT_VERSION] = str(contract.version)
            if contract.conformado:
                meta[META_SCHEMA_VERSION] = str(SCHEMA_VERSION)
                meta[META_CONTRACT_SHA256] = contract.sha256()
        if origin_outputs is not None:
            meta[META_ORIGIN_OUTPUTS] = json.dumps(
                list(_normalize_outputs(origin_outputs)), ensure_ascii=False
            )
        return meta

    def _publish(self, target: Path, key: str, staged: list[Path]) -> list[Path]:
        """Move staged parts into ``target`` and drop leftovers of older splits."""
        self._forget_origins(target)
        target.mkdir(parents=True, exist_ok=True)
        names = (
            [f"{key}.parquet"]
            if len(staged) == 1
            else [f"{key}-{i:03d}.parquet" for i in range(1, len(staged) + 1)]
        )
        outputs = [target / name for name in names]
        for path in outputs:  # "a" split in parts collides with the key "a-001"
            owner = _footer(path).get(META_FILE_KEY) if path.exists() else key
            if owner not in (None, key):
                raise LakeError(
                    f"{path.name} already belongs to file key {owner!r}; "
                    f"refusing to overwrite it with {key!r}"
                )
        hop_dir = self.dataset_dir / TMP_DIRNAME
        if len(staged) > 1:
            # Parts staged on another volume (the scratch) are first copied next
            # to the destination, so the renames below run back to back and the
            # window in which old and new parts coexist stays short.
            moved: list[Path] = []
            copies: list[Path] = []
            try:
                for tmp in staged:
                    if _same_volume(tmp, target):
                        moved.append(tmp)
                    else:
                        copy = _copy_to(tmp, hop_dir)
                        copies.append(copy)
                        moved.append(copy)
            except BaseException:
                for copy in copies:  # no half-copied set left in the dataset
                    copy.unlink(missing_ok=True)
                _rmdir_if_empty_tmp(hop_dir)
                raise
            for tmp, new in zip(staged, moved, strict=True):
                if new is not tmp:
                    tmp.unlink(missing_ok=True)
            staged = moved
        # Highest part first: a partial publish never looks like a complete set.
        for tmp, final in reversed(list(zip(staged, outputs, strict=True))):
            self._move(tmp, final)
        keep = set(outputs)
        for orphan in _part_files(target, key):
            if orphan not in keep:
                orphan.unlink()
        _rmdir_if_empty_tmp(hop_dir)
        return outputs

    def _save_descriptor(
        self,
        partitions: dict[str, Any],
        contract: DataContract | None,
        converter: str,
    ) -> None:
        descriptor = self.descriptor
        if not descriptor.partition_keys and partitions:
            descriptor.partition_keys = list(partitions)
        descriptor.partition_types = _declared_types(descriptor)
        if contract is not None:
            descriptor.contract_id = contract.dataset_id
            descriptor.contract_version = contract.version
        descriptor.converter = converter
        # An unchanged descriptor is not written again: the file already holds
        # these bytes, flushed by the write that put them there, so another
        # temporary file, flush and rename would only repeat it (it ran once per
        # group, as long as the flush of the Parquet itself).
        path = self.dataset_dir / DESCRIPTOR_FILENAME
        try:
            if path.read_text(encoding="utf-8") == descriptor.to_json():
                return
        except (OSError, ValueError):
            pass
        descriptor.save(self.dataset_dir)
