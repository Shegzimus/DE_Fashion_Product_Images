from pathlib import Path

import pytest

from fashion_dataset.cli import main
from fashion_dataset.config import Settings
from tests.fixture_data import FixtureInfo


def test_verify_raw_reports_counts(
    settings: Settings, raw_dataset: FixtureInfo, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--data-dir", str(settings.data_dir), "verify-raw"]) == 0
    assert f"{len(raw_dataset.product_ids)} style files" in capsys.readouterr().out


def test_missing_raw_data_exits_with_an_error_message(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--data-dir", str(tmp_path), "verify-raw"]) == 1
    assert "--allow-download" in capsys.readouterr().err


def test_parse_runs_then_skips(
    settings: Settings, raw_dataset: FixtureInfo, capsys: pytest.CaptureFixture[str]
) -> None:
    assert raw_dataset
    argv = ["--data-dir", str(settings.data_dir), "parse"]
    assert main(argv) == 0
    assert "parse done" in capsys.readouterr().out
    assert main(argv) == 0
    assert "skipped (up to date)" in capsys.readouterr().out
    assert main([*argv, "--force"]) == 0
    assert "parse done" in capsys.readouterr().out


def test_data_dir_defaults_to_the_environment(
    settings: Settings,
    raw_dataset: FixtureInfo,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert raw_dataset
    monkeypatch.setenv("FASHION_DATA_DIR", str(settings.data_dir))
    assert main(["verify-raw"]) == 0
    assert "style files" in capsys.readouterr().out


def test_images_runs_then_skips_and_honours_limit(
    settings: Settings,
    raw_dataset: FixtureInfo,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert raw_dataset
    monkeypatch.setenv("FASHION_WORKERS", "1")
    monkeypatch.setenv("FASHION_IMAGE_BATCH_SIZE", "10")
    monkeypatch.setenv("FASHION_IMAGE_SIZE", "64")
    argv = ["--data-dir", str(settings.data_dir), "images"]
    assert main([*argv, "--limit", "20"]) == 0
    assert "images: 19 processed, 1 errors, 2 batches (0 skipped)" in capsys.readouterr().out
    assert main([*argv, "--limit", "20"]) == 0
    assert "2 batches (2 skipped)" in capsys.readouterr().out
    assert main([*argv, "--force"]) == 0
    assert "(0 skipped)" in capsys.readouterr().out
