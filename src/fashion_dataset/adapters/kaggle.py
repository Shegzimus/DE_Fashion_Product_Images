import importlib
from typing import TYPE_CHECKING, Protocol, cast

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


class KaggleDownloader(Protocol):
    def download(self, dataset: str, destination: Path) -> None: ...


class _KaggleApi(Protocol):
    def authenticate(self) -> None: ...

    def dataset_download_files(
        self, dataset: str, path: str, *, unzip: bool, quiet: bool
    ) -> None: ...


class KaggleApiDownloader:
    """Downloads and unzips a Kaggle dataset. The ``kaggle`` package ships no type information,
    so it is imported lazily here and nowhere else."""

    def download(self, dataset: str, destination: Path) -> None:
        module = importlib.import_module("kaggle.api.kaggle_api_extended")
        api = cast("Callable[[], _KaggleApi]", module.KaggleApi)()
        api.authenticate()
        destination.mkdir(parents=True, exist_ok=True)
        api.dataset_download_files(dataset, str(destination), unzip=True, quiet=False)
