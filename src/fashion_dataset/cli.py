import argparse
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from fashion_dataset.config import Settings
from fashion_dataset.ingest import RawDataMissingError, verify_raw
from fashion_dataset.pipeline import (
    QualityGateError,
    StageInputMissingError,
    run_curate,
    run_images,
    run_parse,
)

if TYPE_CHECKING:
    from collections.abc import Sequence


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fashion-ds", description=__doc__)
    parser.add_argument("--data-dir", type=Path, help="Root data directory (default: ./data)")
    commands = parser.add_subparsers(dest="command", required=True)

    verify = commands.add_parser("verify-raw", help="Check and fingerprint the local raw dataset")
    verify.add_argument(
        "--allow-download",
        action="store_true",
        help="Download from Kaggle if the raw dataset is missing",
    )

    parse = commands.add_parser("parse", help="Parse every raw source into interim Parquet")
    parse.add_argument("--force", action="store_true", help="Re-run even if up to date")
    parse.add_argument("--allow-download", action="store_true")

    images = commands.add_parser("images", help="Standardize raw images into Parquet batches")
    images.add_argument("--force", action="store_true", help="Rebuild every batch")
    images.add_argument("--limit", type=int, help="Only process the first N images by id")
    images.add_argument("--allow-download", action="store_true")

    curate = commands.add_parser(
        "curate", help="Quarantine unusable products, assign splits, build labels and statistics"
    )
    curate.add_argument("--force", action="store_true", help="Re-run even if up to date")
    curate.add_argument("--allow-download", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    try:
        manifest = verify_raw(settings, allow_download=args.allow_download)
    except RawDataMissingError as error:
        sys.stderr.write(f"error: {error}\n")
        return 1
    sys.stdout.write(
        f"raw: {manifest.style_json_count} style files, {manifest.image_count} images "
        f"({manifest.image_bytes / 1e9:.1f} GB)\n"
    )
    if args.command == "parse":
        summary = run_parse(settings, manifest, force=args.force)
        state = "skipped (up to date)" if summary.skipped else "done"
        sys.stdout.write(
            f"parse {state}: {summary.styles_rows} styles rows, {summary.images_rows} image rows, "
            f"{summary.products} products, {summary.failures} failures\n"
        )
    if args.command == "images":
        result = run_images(settings, manifest, force=args.force, limit=args.limit)
        sys.stdout.write(
            f"images: {result.processed} processed, {result.errors} errors, "
            f"{result.batches} batches ({result.skipped_batches} skipped)\n"
        )
    if args.command == "curate":
        try:
            curated = run_curate(settings, force=args.force)
        except (StageInputMissingError, QualityGateError) as error:
            sys.stderr.write(f"error: {error}\n")
            return 1
        state = "skipped (up to date)" if curated.skipped else "done"
        sys.stdout.write(
            f"curate {state}: {curated.products} products, {curated.kept} kept, "
            f"{curated.quarantined} quarantined; "
            f"train/validation/test = {curated.train}/{curated.validation}/{curated.test}\n"
        )
    return 0
