from dataclasses import dataclass
from typing import TYPE_CHECKING

from fashion_dataset.export import MANIFEST_NAME, load_manifest
from fashion_dataset.validate import validate_dataset

if TYPE_CHECKING:
    from pathlib import Path

    from fashion_dataset.adapters.gcs import ObjectStore


class InvalidDatasetError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class UploadResult:
    uris: tuple[str, ...]
    bytes: int


def object_prefix(directory: Path) -> str:
    """``fashion-product-images-ml/v1.0.0``: the dataset folder name and its version folder."""
    return f"{directory.parent.name}/{directory.name}"


def publish_dataset(
    directory: Path, store: ObjectStore, *, bucket: str, prefix: str | None = None
) -> UploadResult:
    """Uploads a validated dataset directory. The manifest goes last, so a reader that finds it
    can rely on every file it lists already being there."""
    result = validate_dataset(directory)
    if not result.ok:
        raise InvalidDatasetError("; ".join(result.problems))
    root = prefix or object_prefix(directory)
    manifest = load_manifest(directory)
    paths = [file.path for file in manifest.files if file.path != MANIFEST_NAME]
    uris: list[str] = []
    total = 0
    for relative in (*paths, MANIFEST_NAME):
        local = directory / relative
        store.upload(local, bucket, f"{root}/{relative}")
        uris.append(f"gs://{bucket}/{root}/{relative}")
        total += local.stat().st_size
    return UploadResult(uris=tuple(uris), bytes=total)
