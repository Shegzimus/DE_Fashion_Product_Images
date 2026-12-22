import io
from typing import TYPE_CHECKING

import polars as pl
import pytest
from PIL import Image

from fashion_dataset.card import hf_features
from fashion_dataset.cli import main
from fashion_dataset.config import Settings
from fashion_dataset.export import (
    DATASET_VERSION,
    dataset_dir,
    load_manifest,
    run_export,
)
from fashion_dataset.ingest import RawManifest, verify_raw
from fashion_dataset.pipeline import StageInputMissingError, run_curate, run_images, run_parse
from fashion_dataset.validate import validate_dataset
from tests.fixture_data import CORRUPT_IMAGE_ID, DUPLICATE_IMAGE_IDS, MISSING_IMAGE_IDS, FixtureInfo

if TYPE_CHECKING:
    from pathlib import Path


def _build(settings: Settings) -> RawManifest:
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    run_images(settings, manifest)
    run_curate(settings)
    return manifest


def _shards(root: Path) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(path) for path in sorted((root / "data").glob("*.parquet"))])


def test_export_writes_a_valid_versioned_dataset(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    summary = run_export(settings)
    root = dataset_dir(settings)
    assert root.name == f"v{DATASET_VERSION}"
    assert summary.path == root
    assert not summary.skipped
    assert summary.rows == 35

    shards = _shards(root)
    excluded = {CORRUPT_IMAGE_ID, *DUPLICATE_IMAGE_IDS, *MISSING_IMAGE_IDS}
    assert shards.height == 35
    assert excluded.isdisjoint(shards["product_id"].to_list())
    assert {"image", "caption", "article_type_idx", "group_id", "near_blank"} <= set(shards.columns)

    quarantine = pl.read_parquet(root / "metadata" / "quarantine.parquet")
    assert set(quarantine["product_id"]) == excluded
    products = pl.read_parquet(root / "metadata" / "products.parquet")
    assert products.height == len(raw_dataset.product_ids)

    result = validate_dataset(root)
    assert result.ok, result.problems
    assert result.rows == 35


def test_shard_images_are_square_webp_with_the_hf_struct(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings)
    shard = next((dataset_dir(settings) / "data").glob("train-*.parquet"))
    frame = pl.read_parquet(shard, n_rows=3)
    first = frame["image"][0]
    assert set(first) == {"bytes", "path"}
    assert first["path"] == f"{frame['product_id'][0]}.webp"
    with Image.open(io.BytesIO(first["bytes"])) as decoded:
        assert decoded.format == "WEBP"
        assert decoded.size == (settings.image_size, settings.image_size)


def test_small_shard_limit_splits_files_and_names_them_with_totals(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings, shard_bytes=1)
    names = sorted(path.name for path in (dataset_dir(settings) / "data").glob("train-*"))
    assert len(names) > 1
    assert all(name.endswith(f"-of-{len(names):05d}.parquet") for name in names)
    assert validate_dataset(dataset_dir(settings)).ok


def test_second_export_is_skipped_until_forced_or_inputs_change(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    first = run_export(settings)
    assert run_export(settings).skipped
    assert not run_export(settings, force=True).skipped
    assert not run_export(settings, shard_bytes=1).skipped
    assert first.rows == run_export(settings, shard_bytes=1).rows


def test_the_dataset_card_and_label_files_describe_what_was_built(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings)
    root = dataset_dir(settings)
    card = (root / "README.md").read_text()
    assert card.startswith("---\n")
    assert "dtype: image" in card
    assert "path: data/train-*.parquet" in card
    assert "path: data/test-*.parquet" not in card
    assert "no_image" in (root / "quality_report.md").read_text()
    manifest = load_manifest(root)
    assert {file.path for file in manifest.files} >= {"label_maps.json", "stats.json", "README.md"}
    assert manifest.split_sizes["train"] > 0


def test_export_needs_curated_inputs(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    with pytest.raises(StageInputMissingError, match="curate"):
        run_export(settings)


def test_validation_catches_tampering_and_leakage(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings)
    root = dataset_dir(settings)
    assert validate_dataset(root).ok

    (root / "stats.json").write_text("{}")
    assert any("stats.json" in problem for problem in validate_dataset(root).problems)

    (root / "manifest.json").unlink()
    assert validate_dataset(root).problems == ("manifest.json is missing",)


def test_validation_flags_a_missing_shard_and_wrong_labels(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings, force=True)
    root = dataset_dir(settings)
    (root / "label_maps.json").write_text(
        (root / "label_maps.json").read_text().replace('"Men"', '"Zzz"')
    )
    problems = validate_dataset(root).problems
    assert any("label_maps.json" in problem for problem in problems)
    assert any("gender indices disagree" in problem for problem in problems)
    for shard in (root / "data").glob("*.parquet"):
        shard.unlink()
    assert "no data shards found" in validate_dataset(root).problems


def test_hf_features_map_images_and_scalars() -> None:
    features = hf_features(
        {
            "image": pl.Struct({"bytes": pl.Binary, "path": pl.String}),
            "price": pl.Float64(),
            "year": pl.Int64(),
            "flag": pl.Boolean(),
            "name": pl.String(),
        }
    )
    assert features["image"] == {"_type": "Image"}
    assert features["price"] == {"dtype": "float64", "_type": "Value"}
    assert features["flag"]["dtype"] == "bool"
    assert features["name"]["dtype"] == "string"


def test_cli_build_then_validate(
    settings: Settings,
    raw_dataset: FixtureInfo,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert raw_dataset
    for name, value in (("WORKERS", "1"), ("IMAGE_BATCH_SIZE", "15"), ("IMAGE_SIZE", "64")):
        monkeypatch.setenv(f"FASHION_{name}", value)
    argv = ["--data-dir", str(settings.data_dir)]
    assert main([*argv, "validate"]) == 1
    assert "manifest.json is missing" in capsys.readouterr().err
    assert main([*argv, "build"]) == 0
    assert "export done: 35 rows" in capsys.readouterr().out
    assert main([*argv, "build"]) == 0
    assert "export skipped (up to date)" in capsys.readouterr().out
    assert main([*argv, "validate"]) == 0
    assert "valid:" in capsys.readouterr().out
    assert main([*argv, "export"]) == 0


def test_validation_detects_a_group_shared_between_splits(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _build(settings)
    run_export(settings)
    root = dataset_dir(settings)
    train = _shards(root).filter(pl.col("split") == "train")
    validation_shard = next((root / "data").glob("validation-*.parquet"))
    pl.read_parquet(validation_shard).with_columns(
        group_id=pl.lit(train["group_id"][0], dtype=pl.Int64)
    ).write_parquet(validation_shard)
    problems = validate_dataset(root).problems
    assert any("image groups span more than one split" in problem for problem in problems)
