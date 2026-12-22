import importlib
from typing import TYPE_CHECKING, Protocol, cast

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


class ObjectStore(Protocol):
    def upload(self, local_path: Path, bucket: str, object_name: str) -> None: ...


class _Blob(Protocol):
    def upload_from_filename(self, filename: str) -> None: ...


class _Bucket(Protocol):
    def blob(self, blob_name: str) -> _Blob: ...


class _Client(Protocol):
    def bucket(self, bucket_name: str) -> _Bucket: ...


class GoogleCloudStorage:
    """Uploads files with Application Default Credentials. The Google client is imported lazily
    here and nowhere else, so its types never reach the rest of the code."""

    def __init__(self, project: str | None = None) -> None:
        module = importlib.import_module("google.cloud.storage")
        client_class = cast("Callable[..., _Client]", module.Client)
        self._client = client_class(project=project)

    def upload(self, local_path: Path, bucket: str, object_name: str) -> None:
        self._client.bucket(bucket).blob(object_name).upload_from_filename(str(local_path))
