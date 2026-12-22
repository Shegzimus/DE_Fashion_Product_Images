from pathlib import Path

import pytest
from pydantic import ValidationError

from fashion_dataset.config import DATASET_DIRNAME, Settings


def test_default_data_dir_is_absolute() -> None:
    assert Settings().data_dir.is_absolute()


def test_environment_overrides_use_the_fashion_prefix(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FASHION_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FASHION_WORKERS", "3")
    settings = Settings()
    assert settings.data_dir == tmp_path
    assert settings.workers == 3


def test_derived_paths_hang_off_the_data_dir(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path)
    assert settings.raw_dir == tmp_path / "raw" / DATASET_DIRNAME
    assert settings.styles_csv == settings.raw_dir / "styles.csv"
    assert settings.images_dir == settings.raw_dir / "images"
    assert settings.parse_dir == tmp_path / "interim" / "parse"
    assert settings.processed_dir == tmp_path / "processed"


def test_workers_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        Settings(workers=0)


def test_settings_are_immutable(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path)
    attribute = "workers"
    with pytest.raises(ValidationError):
        setattr(settings, attribute, 2)
