import sys
import types
from pathlib import Path

import pytest

from fashion_dataset.adapters.kaggle import KaggleApiDownloader


class FakeKaggleApi:
    instances: list[FakeKaggleApi] = []  # noqa: RUF012

    def __init__(self) -> None:
        self.authenticated = False
        self.downloads: list[tuple[str, str, bool]] = []
        FakeKaggleApi.instances.append(self)

    def authenticate(self) -> None:
        self.authenticated = True

    def dataset_download_files(self, dataset: str, path: str, *, unzip: bool, quiet: bool) -> None:
        assert self.authenticated
        assert quiet is False
        self.downloads.append((dataset, path, unzip))


def test_downloader_authenticates_then_downloads_and_unzips(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = types.ModuleType("kaggle.api.kaggle_api_extended")
    module.__dict__["KaggleApi"] = FakeKaggleApi
    for name in ("kaggle", "kaggle.api"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "kaggle.api.kaggle_api_extended", module)

    destination = tmp_path / "raw"
    KaggleApiDownloader().download("owner/dataset", destination)

    assert destination.is_dir()
    (api,) = FakeKaggleApi.instances
    assert api.downloads == [("owner/dataset", str(destination), True)]
