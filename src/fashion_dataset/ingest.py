import hashlib
import os
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from fashion_dataset.adapters.kaggle import KaggleApiDownloader, KaggleDownloader
from fashion_dataset.config import KAGGLE_DATASET, Settings

IMAGE_SUFFIXES = frozenset({".jpg", ".jpeg", ".png"})


class RawDataMissingError(RuntimeError):
    pass


class RawManifest(BaseModel):
    model_config = ConfigDict(frozen=True)

    style_json_count: int
    image_count: int
    image_bytes: int
    styles_csv_sha256: str
    images_csv_sha256: str

    def digest(self) -> str:
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


def verify_raw(
    settings: Settings,
    *,
    allow_download: bool = False,
    downloader: KaggleDownloader | None = None,
) -> RawManifest:
    """Fingerprints the local raw dataset. Downloads from Kaggle only if it is missing and
    ``allow_download`` is set."""
    if _missing_paths(settings):
        if not allow_download:
            raise RawDataMissingError(_missing_message(settings))
        (downloader or KaggleApiDownloader()).download(KAGGLE_DATASET, settings.raw_dir.parent)
        if _missing_paths(settings):
            raise RawDataMissingError(_missing_message(settings))

    manifest = _fingerprint(settings)
    if manifest.style_json_count == 0 or manifest.image_count == 0:
        raise RawDataMissingError(
            f"{settings.raw_dir} has {manifest.style_json_count} style files and "
            f"{manifest.image_count} images; both must be non-empty"
        )
    settings.raw_manifest_path.parent.mkdir(parents=True, exist_ok=True)
    settings.raw_manifest_path.write_text(manifest.model_dump_json(indent=2))
    return manifest


def _missing_paths(settings: Settings) -> list[Path]:
    required = (settings.styles_csv, settings.images_csv, settings.styles_dir, settings.images_dir)
    return [path for path in required if not path.exists()]


def _missing_message(settings: Settings) -> str:
    missing = ", ".join(str(path) for path in _missing_paths(settings))
    return (
        f"Raw dataset incomplete under {settings.raw_dir} (missing: {missing}). "
        "Place the Kaggle dataset there, or pass --allow-download."
    )


def _fingerprint(settings: Settings) -> RawManifest:
    style_json_count = sum(
        1 for entry in os.scandir(settings.styles_dir) if entry.name.endswith(".json")
    )
    image_count = 0
    image_bytes = 0
    for entry in os.scandir(settings.images_dir):
        if Path(entry.name).suffix.lower() in IMAGE_SUFFIXES:
            image_count += 1
            image_bytes += entry.stat().st_size
    return RawManifest(
        style_json_count=style_json_count,
        image_count=image_count,
        image_bytes=image_bytes,
        styles_csv_sha256=_sha256(settings.styles_csv),
        images_csv_sha256=_sha256(settings.images_csv),
    )


def _sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()
