"""File-system helpers of the lake writers: SHA-256 of a raw file, durable
rename across volumes and the streaming rewrite of Parquet metadata."""

from __future__ import annotations

import errno
import os
import shutil
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.manifests import trusted_sha256

from quantilica.analytics.lake_modelo import TMP_DIRNAME, TMP_SUFFIX
from quantilica.analytics.lake_parquet import parquet_options, plain_schema


def sha256_file(path: str | os.PathLike[str]) -> str:
    """SHA-256 of a raw file, reusing the digest of its sidecar when it is trusted.

    Every write path of :class:`LakeWriter` hashes its raw input through this
    module-level name, which delegates to
    :func:`quantilica.core.manifests.trusted_sha256`: with a valid
    ``<file>.manifest.json`` whose size and mtime agree with the file, the bytes
    are not read (they may live on a network mount, where reading them on every
    build means downloading the source again). It stays a plain function of this
    module, looked up at call time, so that callers can still replace
    ``quantilica.analytics.lake.sha256_file`` to count or cache hashes; the
    audit (``lake_audit``) keeps its own, always-reading hash.
    """
    return trusted_sha256(path)


def _rewrite_parquet_metadata(path: Path, meta: dict[str, str]) -> None:
    """Stream-rewrite Parquet file metadata without loading the table into RAM."""
    options = parquet_options()
    source = pq.ParquetFile(path)
    target = plain_schema(source.schema_arrow).with_metadata(
        {k.encode(): v.encode() for k, v in meta.items()}
    )
    tmp = path.with_name(path.name + ".meta")
    try:
        with pq.ParquetWriter(tmp, target, **options.pyarrow()) as writer:
            for batch in source.iter_batches(batch_size=options.row_group_size):
                writer.write_table(
                    pa.Table.from_batches([batch]).cast(target),
                    row_group_size=options.row_group_size,
                )
        source.close()
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _existing_ancestor(path: Path) -> Path:
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def _same_volume(a: Path, b: Path) -> bool:
    """Whether ``a`` and ``b`` (or their nearest existing ancestors) share a device."""
    try:
        return (
            os.stat(_existing_ancestor(a)).st_dev
            == os.stat(_existing_ancestor(b)).st_dev
        )
    except OSError:
        return False


def _copy_to(tmp: Path, hop_dir: Path) -> Path:
    """Copy ``tmp`` into ``hop_dir`` (flushed to disk); returns the copy's path."""
    hop_dir.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=hop_dir, prefix=".", suffix=TMP_SUFFIX)
    os.close(fd)
    hop = Path(name)
    try:
        shutil.copyfile(tmp, hop)
        with open(hop, "rb+") as fh:
            os.fsync(fh.fileno())
    except BaseException:
        hop.unlink(missing_ok=True)
        raise
    return hop


def _rmdir_if_empty_tmp(directory: Path) -> None:
    """Remove a ``.tmp`` directory that a cross-volume copy left empty."""
    if directory.name == TMP_DIRNAME:
        try:
            directory.rmdir()
        except OSError:
            pass


_CROSS_VOLUME_ERRNOS = frozenset(
    {errno.EXDEV, errno.EINVAL, errno.ENOTSUP, errno.EPERM}
)


def _durable_replace(tmp: Path, final: Path, hop_dir: Path | None = None) -> None:
    """``os.replace`` after flushing ``tmp`` to disk.

    Without the flush, a power loss right after the rename can leave ``final``
    with a truncated body (seen on Windows: "Parquet magic bytes not found"),
    and in a grouped file the old per-member files are already gone.

    When ``tmp`` is on another volume (the scratch directory), the rename is
    not possible: the file is copied next to ``final`` first (into ``hop_dir``,
    which must be on ``final``'s volume; default ``final``'s directory) and the
    rename is done there, so ``final`` is never seen half written. The volumes
    are compared by device before the rename is tried; a rename that fails with
    ``EXDEV``, ``EINVAL``, ``ENOTSUP`` or ``EPERM`` (what a virtual or network
    disk says for "not on the same volume") also falls back to the copy. Any
    other error (a ``PermissionError`` on an open file, ``ENOSPC``) is raised.
    An empty ``.tmp`` directory left by the copy is removed.
    """
    with open(tmp, "rb+") as fh:
        os.fsync(fh.fileno())
    if _same_volume(tmp, final):
        try:
            os.replace(tmp, final)
            return
        except OSError as exc:
            if exc.errno not in _CROSS_VOLUME_ERRNOS:
                raise
    hop_dir = hop_dir or final.parent
    hop = _copy_to(tmp, hop_dir)
    try:
        os.replace(hop, final)
    except BaseException:
        hop.unlink(missing_ok=True)
        raise
    finally:
        _rmdir_if_empty_tmp(hop_dir)
    tmp.unlink(missing_ok=True)
