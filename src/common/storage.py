"""Storage adapters for the shared Bronze/Silver lake contract."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable


class LocalStorage:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _path(self, path: str) -> Path:
        candidate = (self.root / path).resolve()
        if candidate != self.root.resolve() and self.root.resolve() not in candidate.parents:
            raise ValueError("Storage path escapes LOCAL_STORAGE_ROOT")
        return candidate

    def read_bytes(self, path): return self._path(path).read_bytes()
    def write_bytes(self, path, data):
        target = self._path(path); target.parent.mkdir(parents=True, exist_ok=True); target.write_bytes(data)
    def exists(self, path): return self._path(path).exists()
    def list_paths(self, prefix) -> list[str]:
        base = self._path(prefix)
        if not base.exists(): return []
        return [p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file()]


class AzureBlobStorage:
    def __init__(self, connection_string: str, container: str):
        try:
            from azure.storage.blob import BlobServiceClient
        except ImportError as exc:
            raise ImportError("Install azure-storage-blob for Azure storage support") from exc
        self._container = BlobServiceClient.from_connection_string(connection_string).get_container_client(container)

    def read_bytes(self, path): return self._container.download_blob(path).readall()
    def write_bytes(self, path, data): self._container.upload_blob(path, data, overwrite=False)
    def exists(self, path): return self._container.get_blob_client(path).exists()
    def list_paths(self, prefix) -> list[str]: return [b.name for b in self._container.list_blobs(name_starts_with=prefix)]


def storage_from_env():
    mode = os.getenv("STORAGE_MODE", "local").lower()
    if mode == "local":
        return LocalStorage(os.getenv("LOCAL_STORAGE_ROOT", "data/lake"))
    if mode == "azure":
        return AzureBlobStorage(os.environ["AZURE_STORAGE_CONNECTION_STRING"], os.getenv("AZURE_STORAGE_CONTAINER", "manufacturing"))
    raise ValueError("STORAGE_MODE must be 'local' or 'azure'")
