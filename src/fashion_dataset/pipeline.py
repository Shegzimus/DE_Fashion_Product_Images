import shutil
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from itertools import count, repeat
from typing import TYPE_CHECKING

import polars as pl
from pydantic import BaseModel, ConfigDict, ValidationError

from fashion_dataset.images import (
    discover_images,
    plan_batches,
    process_batch,
    remove_stale_batches,
)
from fashion_dataset.parse.images_csv import images_csv_frame, parse_images_csv
from fashion_dataset.parse.styles_csv import parse_styles_csv, styles_csv_frame
from fashion_dataset.parse.styles_json import parse_style_files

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


def run_images(
    settings: Settings, manifest: RawManifest, *, force: bool = False, limit: int | None = None
) -> ImagesSummary:
    """Standardizes every raw image into resumable Parquet batches under ``interim/images``.
    A batch whose inputs and config are unchanged is skipped."""
    sources = discover_images(settings.images_dir)[:limit]
    batches = plan_batches(sources, settings.image_batch_size)
    out_dir = settings.image_batches_dir
    if force:
        shutil.rmtree(out_dir, ignore_errors=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    remove_stale_batches(out_dir, len(batches))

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
