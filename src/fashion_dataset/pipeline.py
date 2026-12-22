import hashlib
import json
import shutil
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from itertools import count, repeat
from typing import TYPE_CHECKING

import polars as pl
from pydantic import BaseModel, ConfigDict, ValidationError

from fashion_dataset.images import (
    BATCH_KEY_METADATA,
    discover_images,
    plan_batches,
    process_batch,
    remove_stale_batches,
)
from fashion_dataset.labels import add_label_indices, build_label_maps
from fashion_dataset.parse.images_csv import images_csv_frame, parse_images_csv
from fashion_dataset.parse.styles_csv import parse_styles_csv, styles_csv_frame
from fashion_dataset.parse.styles_json import (
    parse_style_files,
    pivot_top_attributes,
    scan_style_table,
)
from fashion_dataset.quality import IMAGE_STAT_COLUMNS, curate_products
from fashion_dataset.splits import build_split_table
from fashion_dataset.stats import ChannelStats, compute_channel_stats
from fashion_dataset.types import Split

if TYPE_CHECKING:
    from fashion_dataset.config import Settings
    from fashion_dataset.images import BatchSummary
    from fashion_dataset.ingest import RawManifest
    from fashion_dataset.parse.models import ParseFailure

PARSER_VERSION = 1
FAILURES_SCHEMA = pl.Schema({"source": pl.String, "location": pl.String, "error": pl.String})


class ParseStamp(BaseModel):
    model_config = ConfigDict(frozen=True)

    raw_digest: str
    parser_version: int
    styles_rows: int
    images_rows: int
    products: int
    failures: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseSummary:
    styles_rows: int
    images_rows: int
    products: int
    failures: int
    skipped: bool


def run_parse(settings: Settings, manifest: RawManifest, *, force: bool = False) -> ParseSummary:
    """Parses every raw source into Parquet under ``interim/parse``. Skipped when the raw data
    and parser version are unchanged since the last successful run."""
    stamp_path = settings.parse_dir / "stamp.json"
    digest = manifest.digest()
    previous = _read_stamp(settings)
    if (
        not force
        and previous is not None
        and previous.raw_digest == digest
        and previous.parser_version == PARSER_VERSION
    ):
        return _summary(previous, skipped=True)

    shutil.rmtree(settings.parse_dir, ignore_errors=True)
    settings.parse_dir.mkdir(parents=True)

    styles = parse_styles_csv(settings.styles_csv)
    images = parse_images_csv(settings.images_csv)
    styles_csv_frame(styles.rows).write_parquet(settings.parse_dir / "styles_csv.parquet")
    images_csv_frame(images.rows).write_parquet(settings.parse_dir / "images_csv.parquet")
    styles_json = parse_style_files(
        settings.styles_dir,
        settings.parse_dir / "styles_json",
        chunk_size=settings.parse_chunk_size,
        workers=settings.workers,
    )

    failures = (*styles.failures, *images.failures, *styles_json.failures)
    _failures_frame(failures).write_parquet(settings.parse_dir / "failures.parquet")

    stamp = ParseStamp(
        raw_digest=digest,
        parser_version=PARSER_VERSION,
        styles_rows=len(styles.rows),
        images_rows=len(images.rows),
        products=styles_json.product_count,
        failures=len(failures),
    )
    stamp_path.write_text(stamp.model_dump_json(indent=2))
    return _summary(stamp, skipped=False)


def _read_stamp(settings: Settings) -> ParseStamp | None:
    path = settings.parse_dir / "stamp.json"
    if not path.exists():
        return None
    try:
        return ParseStamp.model_validate_json(path.read_text())
    except ValidationError:
        return None


def _summary(stamp: ParseStamp, *, skipped: bool) -> ParseSummary:
    return ParseSummary(
        styles_rows=stamp.styles_rows,
        images_rows=stamp.images_rows,
        products=stamp.products,
        failures=stamp.failures,
        skipped=skipped,
    )


def _failures_frame(failures: tuple[ParseFailure, ...]) -> pl.DataFrame:
    return pl.DataFrame(
        [{"source": f.source, "location": f.location, "error": f.error} for f in failures],
        schema=FAILURES_SCHEMA,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class ImagesSummary:
    batches: int
    skipped_batches: int
    processed: int
    errors: int


def prepare_image_batches(
    settings: Settings, *, force: bool = False, limit: int | None = None
) -> int:
    """Plans the batches and clears stale output; returns the batch count. Each batch can then
    be run on its own with ``run_image_batch``."""
    batches = plan_batches(discover_images(settings.images_dir)[:limit], settings.image_batch_size)
    if force:
        shutil.rmtree(settings.image_batches_dir, ignore_errors=True)
    settings.image_batches_dir.mkdir(parents=True, exist_ok=True)
    remove_stale_batches(settings.image_batches_dir, len(batches))
    return len(batches)


def run_image_batch(
    settings: Settings, manifest: RawManifest, index: int, *, limit: int | None = None
) -> BatchSummary:
    batches = plan_batches(discover_images(settings.images_dir)[:limit], settings.image_batch_size)
    return process_batch(
        batches[index], settings.image_config, settings.image_batches_dir, index, manifest.digest()
    )


def run_images(
    settings: Settings, manifest: RawManifest, *, force: bool = False, limit: int | None = None
) -> ImagesSummary:
    """Standardizes every raw image into resumable Parquet batches under ``interim/images``.
    A batch whose inputs and config are unchanged is skipped."""
    sources = discover_images(settings.images_dir)[:limit]
    batches = plan_batches(sources, settings.image_batch_size)
    out_dir = settings.image_batches_dir
    prepare_image_batches(settings, force=force, limit=limit)

    config = settings.image_config
    digest = manifest.digest()
    summaries: list[BatchSummary]
    if settings.workers == 1:
        summaries = [
            process_batch(batch, config, out_dir, index, digest)
            for index, batch in enumerate(batches)
        ]
    else:
        with ProcessPoolExecutor(max_workers=settings.workers) as pool:
            summaries = list(
                pool.map(
                    process_batch,
                    batches,
                    repeat(config),
                    repeat(out_dir),
                    count(),
                    repeat(digest),
                )
            )
    return ImagesSummary(
        batches=len(summaries),
        skipped_batches=sum(summary.skipped for summary in summaries),
        processed=sum(summary.processed for summary in summaries),
        errors=sum(summary.errors for summary in summaries),
    )


CURATE_VERSION = 1


class StageInputMissingError(RuntimeError):
    pass


class QualityGateError(RuntimeError):
    pass


class CurateStamp(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: str
    products: int
    kept: int
    quarantined: int
    train: int
    validation: int
    test: int


class DatasetStats(BaseModel):
    model_config = ConfigDict(frozen=True)

    split_sizes: dict[str, int]
    class_counts: dict[str, dict[str, dict[str, int]]]
    channel_stats: ChannelStats


@dataclass(frozen=True, slots=True, kw_only=True)
class CurateSummary:
    products: int
    kept: int
    quarantined: int
    train: int
    validation: int
    test: int
    skipped: bool


def run_curate(settings: Settings, *, force: bool = False) -> CurateSummary:
    """Merges the parsed sources and image results, quarantines unusable products, assigns
    leak-free splits and writes labels, statistics and a quality report to ``interim/curated``."""
    key = _curate_key(settings)
    stamp_path = settings.curated_dir / "stamp.json"
    if not force and stamp_path.exists():
        try:
            previous = CurateStamp.model_validate_json(stamp_path.read_text())
        except ValidationError:
            previous = None
        if previous is not None and previous.key == key:
            return _curate_summary(previous, skipped=True)

    parse_dir = settings.parse_dir
    batches = settings.image_batches_dir
    curated = curate_products(
        products=pivot_top_attributes(
            scan_style_table(parse_dir, "products"), scan_style_table(parse_dir, "attributes")
        ),
        styles_csv=pl.read_parquet(parse_dir / "styles_csv.parquet"),
        images_csv=pl.read_parquet(parse_dir / "images_csv.parquet"),
        image_stats=pl.scan_parquet(batches / "batch-*.parquet")
        .select("product_id", *IMAGE_STAT_COLUMNS)
        .collect(),
        image_errors=pl.scan_parquet(batches / "errors" / "batch-*.parquet").collect(),
    )

    shutil.rmtree(settings.curated_dir, ignore_errors=True)
    settings.curated_dir.mkdir(parents=True)
    (settings.curated_dir / "quality_report.json").write_text(
        curated.report.model_dump_json(indent=2)
    )
    if curated.report.failed_errors:
        names = ", ".join(rule.name for rule in curated.report.failed_errors)
        raise QualityGateError(f"Quality rules failed: {names}. See quality_report.json")

    splits = build_split_table(
        curated.products.filter(pl.col("quarantine_reason").is_null()),
        seed=settings.split_seed,
        min_class_count=settings.min_class_count,
    )
    products = curated.products.join(splits, left_on="id", right_on="product_id", how="left")
    label_maps = build_label_maps(products, min_train_count=settings.min_train_count)
    products = add_label_indices(products, label_maps)

    train_ids = set(products.filter(pl.col("split") == Split.TRAIN.value)["id"].to_list())
    stats = DatasetStats(
        split_sizes={
            split.value: products.filter(pl.col("split") == split.value).height for split in Split
        },
        class_counts={target: _class_counts(products, target) for target in label_maps},
        channel_stats=compute_channel_stats(
            sorted(batches.glob("batch-*.parquet")), train_ids, workers=settings.workers
        ),
    )

    products.write_parquet(settings.curated_dir / "products.parquet", compression="zstd")
    curated.quarantine.write_parquet(settings.curated_dir / "quarantine.parquet")
    (settings.curated_dir / "label_maps.json").write_text(
        _dump_json({target: m.model_dump() for target, m in label_maps.items()})
    )
    (settings.curated_dir / "stats.json").write_text(stats.model_dump_json(indent=2))
    stamp = CurateStamp(
        key=key,
        products=products.height,
        kept=curated.report.kept,
        quarantined=curated.quarantine.height,
        train=stats.split_sizes[Split.TRAIN.value],
        validation=stats.split_sizes[Split.VALIDATION.value],
        test=stats.split_sizes[Split.TEST.value],
    )
    stamp_path.write_text(stamp.model_dump_json(indent=2))
    return _curate_summary(stamp, skipped=False)


def _curate_key(settings: Settings) -> str:
    parse_stamp = _read_stamp(settings)
    batch_files = sorted(settings.image_batches_dir.glob("batch-*.parquet"))
    if parse_stamp is None or not batch_files:
        raise StageInputMissingError("Run `fashion-ds parse` and `fashion-ds images` first")
    batch_keys = [
        pl.read_parquet_metadata(path).get(BATCH_KEY_METADATA, "") for path in batch_files
    ]
    parts = (
        str(CURATE_VERSION),
        parse_stamp.model_dump_json(),
        *batch_keys,
        str(settings.split_seed),
        str(settings.min_class_count),
        str(settings.min_train_count),
    )
    return hashlib.sha256("|".join(parts).encode()).hexdigest()


def _class_counts(products: pl.DataFrame, target: str) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    for split in Split:
        grouped = (
            products.filter((pl.col("split") == split.value) & pl.col(target).is_not_null())
            .group_by(target)
            .len()
            .sort(target)
        )
        counts[split.value] = dict(zip(grouped[target], grouped["len"], strict=True))
    return counts


def _dump_json(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False)


def _curate_summary(stamp: CurateStamp, *, skipped: bool) -> CurateSummary:
    return CurateSummary(
        products=stamp.products,
        kept=stamp.kept,
        quarantined=stamp.quarantined,
        train=stamp.train,
        validation=stamp.validation,
        test=stamp.test,
        skipped=skipped,
    )
