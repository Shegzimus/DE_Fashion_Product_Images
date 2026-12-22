import json
from pathlib import Path

import pytest

from fashion_dataset.config import DATASET_DIRNAME, KAGGLE_DATASET, Settings
from fashion_dataset.ingest import RawDataMissingError, RawManifest, verify_raw
from tests.fixture_data import FixtureInfo, build_raw_dataset


class FakeDownloader:
    def __init__(self, *, produce_data: bool) -> None:
        self.produce_data = produce_data
        self.calls: list[tuple[str, Path]] = []

    def download(self, dataset: str, destination: Path) -> None:
        self.calls.append((dataset, destination))
        if self.produce_data:
            build_raw_dataset(destination / DATASET_DIRNAME)


def test_verify_counts_and_writes_the_manifest(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    manifest = verify_raw(settings)
    assert manifest.style_json_count == len(raw_dataset.product_ids)
    assert manifest.image_count == raw_dataset.image_count
    assert manifest.image_bytes > 0
    on_disk = RawManifest.model_validate(json.loads(settings.raw_manifest_path.read_text()))
    assert on_disk == manifest


def test_digest_is_stable_and_tracks_content(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    first = verify_raw(settings)
    assert verify_raw(settings).digest() == first.digest()
    settings.styles_csv.write_text(settings.styles_csv.read_text() + "\n")
    assert verify_raw(settings).digest() != first.digest()


def test_missing_data_raises_a_clear_error(settings: Settings) -> None:
    with pytest.raises(RawDataMissingError, match="--allow-download") as error:
        verify_raw(settings)
    assert str(settings.styles_csv) in str(error.value)


def test_existing_data_is_never_downloaded(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    downloader = FakeDownloader(produce_data=True)
    verify_raw(settings, allow_download=True, downloader=downloader)
    assert downloader.calls == []


def test_missing_data_is_downloaded_only_when_allowed(settings: Settings) -> None:
    downloader = FakeDownloader(produce_data=True)
    manifest = verify_raw(settings, allow_download=True, downloader=downloader)
    assert downloader.calls == [(KAGGLE_DATASET, settings.raw_dir.parent)]
    assert manifest.image_count > 0


def test_a_download_that_yields_nothing_still_fails(settings: Settings) -> None:
    downloader = FakeDownloader(produce_data=False)
    with pytest.raises(RawDataMissingError):
        verify_raw(settings, allow_download=True, downloader=downloader)


def test_empty_image_directory_is_rejected(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    for image in settings.images_dir.iterdir():
        image.unlink()
    with pytest.raises(RawDataMissingError, match="non-empty"):
        verify_raw(settings)
