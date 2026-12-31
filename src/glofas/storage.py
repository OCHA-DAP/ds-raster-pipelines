"""Where the GloFAS mirror keeps its files: the team blob, or a local folder.

Both classes offer the same few operations on names relative to the mirror's
folder (`glofas/<version>/reanalysis`), so the pipeline code does not care
which one it holds. The local one is what `--mode local` and the tests use.
"""

from __future__ import annotations

import contextlib
import os
import pathlib
import tempfile
from typing import Iterable, Iterator

CONTAINER = "global"
# 32 MB blocks: a slow source never stalls an open Azure write
BLOCK = 32 * 2**20


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise OSError(f"{name} is not set")
    return value


class LocalStorage:
    """The mirror's folder on local disk, laid out as it is in the container."""

    def __init__(self, base_dir, prefix: str):
        self.base_dir = base_dir
        self.root = pathlib.Path(base_dir) / CONTAINER / prefix
        self.description = str(self.root)

    def archive(self, name: str) -> None:
        """A local folder has no storage tiers: nothing to do. See AzureStorage.archive."""
        if not self._path(name).exists():
            raise FileNotFoundError(name)

    def sibling(self, prefix: str) -> "LocalStorage":
        """The folder of another mirror kept beside this one."""
        return LocalStorage(self.base_dir, prefix)

    def _path(self, name: str) -> pathlib.Path:
        return self.root / name

    def size(self, name: str) -> int | None:
        """Size in bytes, or None when there is no such file."""
        path = self._path(name)
        return path.stat().st_size if path.is_file() else None

    def read_bytes(self, name: str) -> bytes:
        return self._path(name).read_bytes()

    def write_bytes(self, name: str, data: bytes) -> None:
        path = self._path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def delete(self, name: str) -> None:
        """Remove one file. Raises if it is not there."""
        self._path(name).unlink()

    def list_sizes(self, folder: str) -> dict[str, int]:
        """File name -> size for the files directly inside `folder`."""
        path = self._path(folder)
        if not path.is_dir():
            return {}
        return {p.name: p.stat().st_size for p in sorted(path.iterdir()) if p.is_file()}

    def upload_stream(
        self, name: str, chunks: Iterable[bytes], length: int | None
    ) -> int:
        """Write a stream of byte chunks to `name`; the file appears only once it is whole."""
        path = self._path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_name(path.name + ".part")
        n = 0
        with open(part, "wb") as f:
            for chunk in chunks:
                f.write(chunk)
                n += len(chunk)
        if length and n != length:
            part.unlink()
            raise OSError(f"{name}: read {n} bytes, expected {length}")
        part.replace(path)
        return n

    @contextlib.contextmanager
    def on_disk(self, name: str) -> Iterator[pathlib.Path]:
        """A path the file can be read from. Here it is the file itself."""
        path = self._path(name)
        if not path.is_file():
            raise FileNotFoundError(path)
        yield path

    def zarr_store(self, read_only: bool = False):
        from zarr.storage import LocalStore

        return LocalStore(self._path("q.zarr"), read_only=read_only)


class AzureStorage:
    """The mirror's folder in the `global` container of the team blob.

    The storage account and the SAS tokens come from the environment, as for
    the other pipelines in this repo: STORAGE_ACCOUNT_<MODE>,
    DSCI_AZ_BLOB_<MODE>_SAS (reads) and DSCI_AZ_BLOB_<MODE>_SAS_WRITE (writes).
    A missing variable raises when it is first needed, naming the variable.
    """

    def __init__(self, mode: str, prefix: str):
        if mode not in ("dev", "prod"):
            raise ValueError(f"mode must be dev or prod, got {mode!r}")
        self.mode = mode
        self.prefix = prefix
        self.account = _env(f"STORAGE_ACCOUNT_{mode.upper()}")
        self._read_sas = f"DSCI_AZ_BLOB_{mode.upper()}_SAS"
        self._write_sas = f"DSCI_AZ_BLOB_{mode.upper()}_SAS_WRITE"
        self.description = f"{mode} blob, {CONTAINER}/{prefix}"

    def archive(self, name: str) -> None:
        """Move one file to the Archive tier: kept at a fraction of the cost, and hours
        of rehydration away from being read again."""
        self._blob(name, write=True).set_standard_blob_tier("Archive")

    def sibling(self, prefix: str) -> "AzureStorage":
        """The folder of another mirror kept beside this one."""
        return AzureStorage(self.mode, prefix)

    def _container(self, write: bool = False):
        from azure.storage.blob import ContainerClient

        return ContainerClient(
            f"https://{self.account}.blob.core.windows.net",
            CONTAINER,
            credential=_env(self._write_sas if write else self._read_sas),
            connection_timeout=300,
            read_timeout=600,
        )

    def _blob(self, name: str, write: bool = False):
        return self._container(write).get_blob_client(f"{self.prefix}/{name}")

    def size(self, name: str) -> int | None:
        blob = self._blob(name)
        return blob.get_blob_properties().size if blob.exists() else None

    def read_bytes(self, name: str) -> bytes:
        return self._blob(name).download_blob(max_concurrency=8).readall()

    def write_bytes(self, name: str, data: bytes) -> None:
        self._blob(name, write=True).upload_blob(data, overwrite=True)

    def delete(self, name: str) -> None:
        """Remove one file. Raises if it is not there."""
        self._blob(name, write=True).delete_blob()

    def list_sizes(self, folder: str) -> dict[str, int]:
        start = f"{self.prefix}/{folder}/"
        return {
            b.name[len(start) :]: b.size
            for b in self._container().list_blobs(name_starts_with=start)
            if "/" not in b.name[len(start) :]
        }

    def upload_stream(
        self, name: str, chunks: Iterable[bytes], length: int | None
    ) -> int:
        """Stream byte chunks into a block blob, one staged block per 32 MB read, so the
        Azure side only ever sees complete blocks (a single upload from a slow stream
        timed out)."""
        from azure.storage.blob import BlobBlock

        blob = self._blob(name, write=True)
        # an earlier aborted upload can leave uncommitted blocks with ids of another
        # length, and the service then rejects every new block (InvalidBlobOrBlock);
        # an empty commit clears them
        blob.commit_block_list([])
        blocks, buf, n = [], bytearray(), 0
        for chunk in chunks:
            buf.extend(chunk)
            if len(buf) >= BLOCK:
                block_id = f"{len(blocks):08d}"
                blob.stage_block(block_id, bytes(buf), timeout=600)
                blocks.append(block_id)
                n += len(buf)
                buf = bytearray()
        if buf:
            block_id = f"{len(blocks):08d}"
            blob.stage_block(block_id, bytes(buf), timeout=600)
            blocks.append(block_id)
            n += len(buf)
        blob.commit_block_list([BlobBlock(b) for b in blocks])
        size = blob.get_blob_properties().size
        if size != n or (length and size != length):
            raise OSError(f"{name}: uploaded {size} bytes, read {n}, expected {length}")
        return size

    @contextlib.contextmanager
    def on_disk(self, name: str) -> Iterator[pathlib.Path]:
        """Download the blob to the node's local disk (Databricks: /local_disk0) and
        remove the copy afterwards."""
        base = None
        if pathlib.Path("/local_disk0").is_dir():
            base = pathlib.Path("/local_disk0/tmp")
            base.mkdir(parents=True, exist_ok=True)
        fd, path = tempfile.mkstemp(suffix=pathlib.Path(name).suffix, dir=base)
        try:
            with os.fdopen(fd, "wb") as f:
                self._blob(name).download_blob(max_concurrency=8).readinto(f)
            yield pathlib.Path(path)
        finally:
            os.unlink(path)

    def zarr_store(self, read_only: bool = False):
        from zarr.storage import FsspecStore

        return FsspecStore.from_url(
            f"abfs://{CONTAINER}/{self.prefix}/q.zarr",
            storage_options={
                "account_name": self.account,
                "sas_token": _env(self._read_sas if read_only else self._write_sas),
            },
            read_only=read_only,
        )
