from pathlib import Path

import polars as pl

from fashion_dataset.config import Settings
from fashion_dataset.ingest import verify_raw
from fashion_dataset.pipeline import PARSER_VERSION, ParseStamp, run_parse
from tests.fixture_data import COMMA_NAMES, FixtureInfo


def _part_count(settings: Settings, table: str) -> int:
    return len(list((settings.parse_dir / "styles_json" / table).glob("part-*.parquet")))


def test_parse_writes_every_output(settings: Settings, raw_dataset: FixtureInfo) -> None:
    summary = run_parse(settings, verify_raw(settings))
    count = len(raw_dataset.product_ids)
    assert (summary.styles_rows, summary.images_rows, summary.products) == (count, count, count)
    assert summary.failures == 0
    assert not summary.skipped
    for name in ("styles_csv", "images_csv", "failures"):
        assert (settings.parse_dir / f"{name}.parquet").exists()
    assert _part_count(settings, "products") == 3
    styles = pl.read_parquet(settings.parse_dir / "styles_csv.parquet")
    assert styles.filter(pl.col("csv_repaired")).height == len(COMMA_NAMES)


def test_second_run_is_skipped_and_leaves_outputs_untouched(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    first = run_parse(settings, manifest)
    stamp = settings.parse_dir / "stamp.json"
    modified = stamp.stat().st_mtime_ns
    second = run_parse(settings, manifest)
    assert second.skipped
    assert (second.products, second.styles_rows) == (first.products, first.styles_rows)
    assert stamp.stat().st_mtime_ns == modified


def test_force_reruns_even_when_current(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    assert not run_parse(settings, manifest, force=True).skipped


def test_changed_raw_data_triggers_a_rerun(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    run_parse(settings, verify_raw(settings))
    settings.images_csv.write_text(settings.images_csv.read_text() + "\n")
    assert not run_parse(settings, verify_raw(settings)).skipped


def test_an_outdated_or_corrupt_stamp_triggers_a_rerun(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    stamp = settings.parse_dir / "stamp.json"

    old = ParseStamp.model_validate_json(stamp.read_text()).model_copy(
        update={"parser_version": PARSER_VERSION - 1}
    )
    stamp.write_text(old.model_dump_json())
    assert not run_parse(settings, manifest).skipped

    stamp.write_text("{broken")
    assert not run_parse(settings, manifest).skipped


def test_stale_parts_from_a_previous_chunk_size_are_removed(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    assert _part_count(settings, "products") == 3
    bigger = Settings(data_dir=tmp_path / "data", workers=1, parse_chunk_size=100)
    run_parse(bigger, manifest, force=True)
    assert _part_count(bigger, "products") == 1


def test_bad_source_files_are_recorded_as_failures(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    (settings.styles_dir / "9999.json").write_text("{not json")
    summary = run_parse(settings, verify_raw(settings))
    assert summary.failures == 1
    failures = pl.read_parquet(settings.parse_dir / "failures.parquet")
    assert failures["source"].to_list() == ["9999.json"]


def test_parallel_workers_produce_the_same_counts(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    manifest = verify_raw(settings)
    parallel = Settings(data_dir=tmp_path / "data", workers=2, parse_chunk_size=15)
    summary = run_parse(parallel, manifest)
    assert summary.products == len(raw_dataset.product_ids)
    products = pl.read_parquet(parallel.parse_dir / "styles_json" / "products" / "*.parquet")
    assert products["id"].n_unique() == len(raw_dataset.product_ids)
