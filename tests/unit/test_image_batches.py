from pathlib import Path

import polars as pl

from fashion_dataset.config import Settings
from fashion_dataset.images import (
    BATCH_KEY_METADATA,
    ERROR_SCHEMA,
    RESULT_SCHEMA,
    ImageConfig,
    ImageSource,
    batch_key,
    batch_path,
    discover_images,
    errors_path,
    plan_batches,
    process_batch,
    remove_stale_batches,
)
from fashion_dataset.ingest import verify_raw
from fashion_dataset.pipeline import prepare_image_batches, run_image_batch, run_images
from fashion_dataset.types import ProductId
from tests.fixture_data import CORRUPT_IMAGE_ID, FixtureInfo

CONFIG = ImageConfig(image_size=32)


def _sources(settings: Settings, ids: range) -> tuple[ImageSource, ...]:
    return tuple(
        ImageSource(product_id=ProductId(pid), path=settings.images_dir / f"{pid}.jpg")
        for pid in ids
    )


def test_discovery_keeps_only_numeric_image_files_sorted_by_id(tmp_path: Path) -> None:
    for name in ("30.jpg", "4.JPG", "100.png", "notes.txt", "abc.jpg", "7.json"):
        (tmp_path / name).write_bytes(b"x")
    found = discover_images(tmp_path)
    assert [int(source.product_id) for source in found] == [4, 30, 100]


def test_batches_are_contiguous_and_cover_everything(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    sources = discover_images(settings.images_dir)
    batches = plan_batches(sources, 15)
    assert [len(batch) for batch in batches] == [15, 15, 8]
    assert tuple(source for batch in batches for source in batch) == sources
    assert plan_batches((), 15) == ()


def test_a_batch_writes_results_errors_and_a_key(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    sources = _sources(settings, range(CORRUPT_IMAGE_ID, CORRUPT_IMAGE_ID + 5))
    summary = process_batch(sources, CONFIG, tmp_path, 0, "raw")
    assert (summary.processed, summary.errors, summary.skipped) == (4, 1, False)
    results = pl.read_parquet(batch_path(tmp_path, 0))
    assert results.schema == RESULT_SCHEMA
    assert results["product_id"].to_list() == [1002, 1003, 1004, 1005]
    errors = pl.read_parquet(errors_path(tmp_path, 0))
    assert errors.schema == ERROR_SCHEMA
    assert errors["product_id"].to_list() == [CORRUPT_IMAGE_ID]
    key = batch_key("raw", CONFIG, sources)
    assert pl.read_parquet_metadata(batch_path(tmp_path, 0))[BATCH_KEY_METADATA] == key


def test_an_unchanged_batch_is_skipped_without_rewriting(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    sources = _sources(settings, range(1002, 1007))
    process_batch(sources, CONFIG, tmp_path, 0, "raw")
    written = batch_path(tmp_path, 0).stat().st_mtime_ns
    again = process_batch(sources, CONFIG, tmp_path, 0, "raw")
    assert again.skipped
    assert (again.processed, again.errors) == (5, 0)
    assert batch_path(tmp_path, 0).stat().st_mtime_ns == written


def test_changed_inputs_invalidate_a_batch(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    sources = _sources(settings, range(1002, 1007))
    process_batch(sources, CONFIG, tmp_path, 0, "raw")
    changed_config = ImageConfig(image_size=48)
    assert not process_batch(sources, changed_config, tmp_path, 0, "raw").skipped
    assert not process_batch(sources, changed_config, tmp_path, 0, "other-raw").skipped
    assert not process_batch(sources[:4], changed_config, tmp_path, 0, "other-raw").skipped


def test_a_damaged_batch_file_is_rebuilt(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    sources = _sources(settings, range(1002, 1005))
    process_batch(sources, CONFIG, tmp_path, 0, "raw")
    batch_path(tmp_path, 0).write_bytes(b"not parquet")
    assert not process_batch(sources, CONFIG, tmp_path, 0, "raw").skipped
    assert pl.read_parquet(batch_path(tmp_path, 0)).height == 3


def test_stale_batches_and_temporary_files_are_removed(tmp_path: Path) -> None:
    (tmp_path / "errors").mkdir()
    for index in range(4):
        batch_path(tmp_path, index).write_bytes(b"x")
        errors_path(tmp_path, index).write_bytes(b"x")
    (tmp_path / "batch-00001.tmp").write_bytes(b"x")
    remove_stale_batches(tmp_path, 2)
    assert sorted(str(path.relative_to(tmp_path)) for path in tmp_path.rglob("*.*")) == [
        "batch-00000.parquet",
        "batch-00001.parquet",
        "errors/batch-00000.parquet",
        "errors/batch-00001.parquet",
    ]


def test_run_images_processes_everything_then_skips(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    manifest = verify_raw(settings)
    first = run_images(settings, manifest)
    assert (first.batches, first.processed, first.errors) == (3, raw_dataset.image_count - 1, 1)
    assert first.skipped_batches == 0
    second = run_images(settings, manifest)
    assert second.skipped_batches == 3
    assert (second.processed, second.errors) == (first.processed, first.errors)


def test_force_rebuilds_every_batch(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_images(settings, manifest)
    assert run_images(settings, manifest, force=True).skipped_batches == 0


def test_limit_shrinks_the_plan_and_drops_stale_batches(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_images(settings, manifest)
    limited = run_images(settings, manifest, limit=10)
    assert (limited.batches, limited.processed + limited.errors) == (1, 10)
    assert [path.name for path in settings.image_batches_dir.glob("batch-*.parquet")] == [
        "batch-00000.parquet"
    ]
    assert not errors_path(settings.image_batches_dir, 1).exists()


def test_parallel_workers_match_the_sequential_result(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_images(settings, manifest)
    parallel = Settings(
        data_dir=tmp_path / "other",
        workers=2,
        image_batch_size=15,
        image_size=64,
    )
    parallel.data_dir.mkdir()
    parallel.raw_dir.parent.mkdir(parents=True)
    parallel.raw_dir.symlink_to(settings.raw_dir)
    summary = run_images(parallel, verify_raw(parallel))
    assert summary.processed == raw_dataset.image_count - 1

    def digests(target: Settings) -> list[tuple[int, str, str]]:
        frame = pl.read_parquet(target.image_batches_dir / "batch-*.parquet").sort("product_id")
        return list(
            zip(
                *(frame[c].to_list() for c in ("product_id", "source_sha256", "dhash")), strict=True
            )
        )

    assert digests(parallel) == digests(settings)


def test_batches_can_be_prepared_and_run_one_at_a_time(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    manifest = verify_raw(settings)
    count = prepare_image_batches(settings)
    assert count == 3
    summaries = [run_image_batch(settings, manifest, index) for index in range(count)]
    assert sum(summary.processed for summary in summaries) == raw_dataset.image_count - 1
    assert sum(summary.errors for summary in summaries) == 1
    assert run_images(settings, manifest).skipped_batches == count


def test_preparing_with_a_limit_removes_stale_batches_and_force_clears_all(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_images(settings, manifest)
    assert prepare_image_batches(settings, limit=10) == 1
    assert not batch_path(settings.image_batches_dir, 1).exists()
    assert batch_path(settings.image_batches_dir, 0).exists()
    prepare_image_batches(settings, force=True)
    assert not batch_path(settings.image_batches_dir, 0).exists()
