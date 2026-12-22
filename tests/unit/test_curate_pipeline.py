import json

import polars as pl
import pytest

from fashion_dataset.cli import main
from fashion_dataset.config import Settings
from fashion_dataset.ingest import RawManifest, verify_raw
from fashion_dataset.pipeline import (
    DatasetStats,
    QualityGateError,
    StageInputMissingError,
    run_curate,
    run_images,
    run_parse,
)
from tests.fixture_data import (
    CORRUPT_IMAGE_ID,
    DUPLICATE_IMAGE_IDS,
    MISSING_IMAGE_IDS,
    FixtureInfo,
)


def _prepare(settings: Settings) -> RawManifest:
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    run_images(settings, manifest)
    return manifest


def test_curate_quarantines_unusable_products_and_splits_the_rest(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    _prepare(settings)
    summary = run_curate(settings)
    assert not summary.skipped
    assert summary.products == len(raw_dataset.product_ids)
    assert summary.quarantined == 5
    assert summary.kept == summary.train + summary.validation + summary.test == 35

    quarantine = pl.read_parquet(settings.curated_dir / "quarantine.parquet")
    reasons = dict(zip(quarantine["product_id"], quarantine["reason"], strict=True))
    assert reasons == {
        CORRUPT_IMAGE_ID: "unreadable_image",
        DUPLICATE_IMAGE_IDS[0]: "conflicting_duplicate",
        DUPLICATE_IMAGE_IDS[1]: "conflicting_duplicate",
        MISSING_IMAGE_IDS[0]: "no_image",
        MISSING_IMAGE_IDS[1]: "no_image",
    }

    products = pl.read_parquet(settings.curated_dir / "products.parquet")
    kept = products.filter(pl.col("quarantine_reason").is_null())
    assert kept["split"].null_count() == 0
    assert products.filter(pl.col("quarantine_reason").is_not_null())["split"].null_count() == 5
    assert {"article_type_idx", "attr_pattern", "discount_pct", "image_link"} <= set(
        products.columns
    )


def test_curate_writes_labels_statistics_and_the_quality_report(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _prepare(settings)
    run_curate(settings)
    label_maps = json.loads((settings.curated_dir / "label_maps.json").read_text())
    assert set(label_maps) >= {"gender", "article_type", "age_group"}
    assert label_maps["gender"]["classes"] == sorted(label_maps["gender"]["classes"])
    stats = DatasetStats.model_validate_json((settings.curated_dir / "stats.json").read_text())
    assert sum(stats.split_sizes.values()) == 35
    assert stats.channel_stats.images == stats.split_sizes["train"]
    assert all(0.0 <= value <= 1.0 for value in stats.channel_stats.mean)
    report = json.loads((settings.curated_dir / "quality_report.json").read_text())
    assert report["quarantined"] == {
        "conflicting_duplicate": 2,
        "no_image": 2,
        "unreadable_image": 1,
    }
    assert report["ids_only_in_csv"] == report["ids_only_in_json"] == 0


def test_second_run_is_skipped_and_force_reruns(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    _prepare(settings)
    first = run_curate(settings)
    second = run_curate(settings)
    assert second.skipped
    assert (second.kept, second.train) == (first.kept, first.train)
    assert not run_curate(settings, force=True).skipped


def test_a_new_seed_or_changed_images_invalidate_the_result(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    manifest = _prepare(settings)
    run_curate(settings)
    reseeded = Settings(
        data_dir=settings.data_dir,
        workers=1,
        parse_chunk_size=15,
        image_batch_size=15,
        image_size=64,
        split_seed=7,
    )
    assert not run_curate(reseeded).skipped
    run_images(settings, manifest, limit=20)
    assert not run_curate(settings).skipped


def test_splits_are_reproducible(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    _prepare(settings)
    run_curate(settings)
    first = pl.read_parquet(settings.curated_dir / "products.parquet").select("id", "split")
    run_curate(settings, force=True)
    again = pl.read_parquet(settings.curated_dir / "products.parquet").select("id", "split")
    assert first.equals(again)


def test_missing_inputs_are_reported(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    with pytest.raises(StageInputMissingError, match="fashion-ds parse"):
        run_curate(settings)


def test_error_level_rule_violations_stop_the_pipeline_but_keep_the_report(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    path = settings.styles_dir / "1010.json"
    payload = json.loads(path.read_text())
    payload["data"]["price"] = -1
    payload["data"]["discountedPrice"] = -1
    path.write_text(json.dumps(payload))
    _prepare(settings)
    with pytest.raises(QualityGateError, match="price_not_negative"):
        run_curate(settings)
    report = json.loads((settings.curated_dir / "quality_report.json").read_text())
    assert any(rule["violations"] for rule in report["rules"] if rule["severity"] == "error")
    assert not (settings.curated_dir / "products.parquet").exists()


def test_cli_curate_reports_and_fails_cleanly(
    settings: Settings,
    raw_dataset: FixtureInfo,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert raw_dataset
    for name, value in (("WORKERS", "1"), ("IMAGE_BATCH_SIZE", "15"), ("IMAGE_SIZE", "64")):
        monkeypatch.setenv(f"FASHION_{name}", value)
    argv = ["--data-dir", str(settings.data_dir)]
    assert main([*argv, "curate"]) == 1
    assert "fashion-ds parse" in capsys.readouterr().err
    assert main([*argv, "parse"]) == 0
    assert main([*argv, "images"]) == 0
    capsys.readouterr()
    assert main([*argv, "curate"]) == 0
    assert "35 kept, 5 quarantined" in capsys.readouterr().out
    assert main([*argv, "curate"]) == 0
    assert "skipped (up to date)" in capsys.readouterr().out
