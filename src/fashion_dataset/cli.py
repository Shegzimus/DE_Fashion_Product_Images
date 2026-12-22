import argparse
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from fashion_dataset.adapters.bigquery import GoogleBigQuery
from fashion_dataset.adapters.gcs import GoogleCloudStorage
from fashion_dataset.config import Settings
from fashion_dataset.export import dataset_dir, run_export
from fashion_dataset.ingest import RawDataMissingError, RawManifest, verify_raw
from fashion_dataset.pipeline import (
    QualityGateError,
    StageInputMissingError,
    run_curate,
    run_images,
    run_parse,
)
from fashion_dataset.publish.gcs import InvalidDatasetError
from fashion_dataset.publish.run import PublishConfigError, check_publish_config, run_publish
from fashion_dataset.validate import validate_dataset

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

    export = commands.add_parser("export", help="Write the versioned ML-ready dataset directory")
    export.add_argument("--force", action="store_true", help="Rebuild even if up to date")
    export.add_argument("--allow-download", action="store_true")

    build = commands.add_parser("build", help="Run parse, images, curate and export in order")
    build.add_argument("--force", action="store_true", help="Re-run every stage")
    build.add_argument("--limit", type=int, help="Only process the first N images by id")
    build.add_argument("--allow-download", action="store_true")

    publish = commands.add_parser(
        "publish", help="Upload the built dataset to Cloud Storage (and optionally BigQuery)"
    )
    publish.add_argument(
        "--bigquery", action="store_true", help="Also load the metadata tables into BigQuery"
    )

    validate = commands.add_parser("validate", help="Check a built dataset against its manifest")
    validate.add_argument("path", type=Path, nargs="?", help="Dataset directory (default: latest)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    if args.command == "validate":
        return _validate(settings, args.path)
    if args.command == "publish":
        return _publish(settings, bigquery=args.bigquery)
    try:
        manifest = verify_raw(settings, allow_download=args.allow_download)
    except RawDataMissingError as error:
        _error(str(error))
        return 1
    _write(
        f"raw: {manifest.style_json_count} style files, {manifest.image_count} images "
        f"({manifest.image_bytes / 1e9:.1f} GB)"
    )
    stages = _STAGES if args.command == "build" else (args.command,)
    force: bool = getattr(args, "force", False)
    limit: int | None = getattr(args, "limit", None)
    try:
        for stage in stages:
            _run_stage(stage, settings, manifest, force=force, limit=limit)
    except (StageInputMissingError, QualityGateError) as error:
        _error(str(error))
        return 1
    return 0


_STAGES = ("parse", "images", "curate", "export")


def _write(message: str) -> None:
    sys.stdout.write(f"{message}\n")


def _error(message: str) -> None:
    sys.stderr.write(f"error: {message}\n")


def _state(*, skipped: bool) -> str:
    return "skipped (up to date)" if skipped else "done"


def _run_stage(
    stage: str, settings: Settings, manifest: RawManifest, *, force: bool, limit: int | None
) -> None:
    match stage:
        case "parse":
            parsed = run_parse(settings, manifest, force=force)
            _write(
                f"parse {_state(skipped=parsed.skipped)}: {parsed.styles_rows} styles rows, "
                f"{parsed.images_rows} image rows, {parsed.products} products, "
                f"{parsed.failures} failures"
            )
        case "images":
            result = run_images(settings, manifest, force=force, limit=limit)
            _write(
                f"images: {result.processed} processed, {result.errors} errors, "
                f"{result.batches} batches ({result.skipped_batches} skipped)"
            )
        case "curate":
            curated = run_curate(settings, force=force)
            _write(
                f"curate {_state(skipped=curated.skipped)}: {curated.products} products, "
                f"{curated.kept} kept, {curated.quarantined} quarantined; "
                f"train/validation/test = {curated.train}/{curated.validation}/{curated.test}"
            )
        case "export":
            exported = run_export(settings, force=force)
            _write(
                f"export {_state(skipped=exported.skipped)}: {exported.rows} rows in "
                f"{exported.shards} shards, {exported.bytes / 1e6:.0f} MB at {exported.path}"
            )
        case _:
            pass


def _validate(settings: Settings, path: Path | None) -> int:
    directory = path or dataset_dir(settings)
    result = validate_dataset(directory)
    if result.ok:
        _write(f"valid: {result.files} files, {result.rows} rows in {directory}")
        return 0
    for problem in result.problems:
        _error(problem)
    return 1


def _publish(settings: Settings, *, bigquery: bool) -> int:
    try:
        check_publish_config(settings, bigquery=bigquery)
        store = GoogleCloudStorage(settings.gcp_project)
        warehouse = GoogleBigQuery(settings.gcp_project, settings.bq_location) if bigquery else None
        summary = run_publish(settings, store, warehouse)
    except (PublishConfigError, InvalidDatasetError, ModuleNotFoundError) as error:
        _error(str(error))
        return 1
    _write(
        f"published {summary.files} files ({summary.bytes / 1e6:.0f} MB) to {summary.destination}"
    )
    for table, rows in summary.tables.items():
        _write(f"bigquery {table}: {rows} rows")
    return 0
