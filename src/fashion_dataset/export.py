import hashlib
import json
import shutil
from dataclasses import dataclass
from importlib.metadata import version as package_version
from typing import TYPE_CHECKING, Final

import polars as pl
from pydantic import BaseModel, ConfigDict, ValidationError

from fashion_dataset.card import (
    CardInputs,
    render_dataset_card,
    render_quality_markdown,
)
from fashion_dataset.labels import LABEL_TARGETS
from fashion_dataset.parse.styles_json import scan_style_table
from fashion_dataset.pipeline import CurateStamp, DatasetStats, StageInputMissingError
from fashion_dataset.quality import FLAG_COLUMNS, QualityReport
from fashion_dataset.types import Split

if TYPE_CHECKING:
    from pathlib import Path

    from fashion_dataset.config import Settings

DATASET_NAME: Final = "fashion-product-images-ml"
DATASET_VERSION: Final = "1.0.0"
EXPORT_FORMAT: Final = 1
MANIFEST_NAME: Final = "manifest.json"
HF_METADATA_KEY: Final = "huggingface"

LABEL_COLUMNS: Final = (*LABEL_TARGETS, *(f"{target}_idx" for target in LABEL_TARGETS))
TEXT_COLUMNS: Final = (
    "name",
    "caption",
    "description",
    "style_note",
    "materials_care_desc",
    "size_fit_desc",
)
NUMERIC_COLUMNS: Final = ("price", "discounted_price", "discount_pct", "year", "rating")
IMAGE_INFO_COLUMNS: Final = ("brand_name", "width", "height", "dhash", "group_id")
METADATA_TABLES: Final = ("attributes", "image_urls", "sizes", "raw_json")


class ManifestFile(BaseModel):
    model_config = ConfigDict(frozen=True)

    path: str
    bytes: int
    sha256: str
    rows: int | None = None


class Manifest(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    version: str
    format: int
    build_key: str
    generator: str
    image_size: int
    greyscale: bool
    split_seed: int
    split_sizes: dict[str, int]
    files: tuple[ManifestFile, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class ExportSummary:
    path: Path
    shards: int
    rows: int
    bytes: int
    skipped: bool


def dataset_dir(settings: Settings) -> Path:
    return settings.processed_dir / DATASET_NAME / f"v{DATASET_VERSION}"


def run_export(
    settings: Settings, *, force: bool = False, shard_bytes: int = 250_000_000
) -> ExportSummary:
    """Writes the versioned dataset directory from the curated tables and image batches. The
    directory is assembled beside its final location and swapped in only when complete."""
    curate_stamp = _read_curate_stamp(settings)
    key = _build_key(settings, curate_stamp, shard_bytes)
    target = dataset_dir(settings)
    if not force and (previous := _read_manifest(target)) is not None and previous.build_key == key:
        return _summary(target, previous, skipped=True)

    staging = target.with_name(f".{target.name}.building")
    shutil.rmtree(staging, ignore_errors=True)
    (staging / "data").mkdir(parents=True)
    (staging / "metadata").mkdir()

    products = pl.read_parquet(settings.curated_dir / "products.parquet")
    kept = _shard_frame(products.filter(pl.col("quarantine_reason").is_null()))
    shards = _write_shards(settings, kept, staging / "data", shard_bytes)
    _write_metadata(settings, products, staging / "metadata")

    curated = settings.curated_dir
    stats = DatasetStats.model_validate_json((curated / "stats.json").read_text())
    report = QualityReport.model_validate_json((curated / "quality_report.json").read_text())
    shutil.copy(curated / "label_maps.json", staging / "label_maps.json")
    shutil.copy(curated / "stats.json", staging / "stats.json")
    shutil.copy(curated / "quality_report.json", staging / "quality_report.json")
    (staging / "quality_report.md").write_text(render_quality_markdown(report))
    (staging / "README.md").write_text(
        render_dataset_card(
            CardInputs(
                version=DATASET_VERSION,
                image_size=settings.image_size,
                greyscale=settings.greyscale,
                stats=stats,
                report=report,
                schema=shards.schema,
                shard_counts=shards.counts,
            )
        )
    )

    manifest = Manifest(
        name=DATASET_NAME,
        version=DATASET_VERSION,
        format=EXPORT_FORMAT,
        build_key=key,
        generator=f"fashion-dataset {package_version('fashion-dataset')}",
        image_size=settings.image_size,
        greyscale=settings.greyscale,
        split_seed=settings.split_seed,
        split_sizes=stats.split_sizes,
        files=_hash_files(staging),
    )
    (staging / MANIFEST_NAME).write_text(manifest.model_dump_json(indent=2))

    shutil.rmtree(target, ignore_errors=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    staging.replace(target)
    return _summary(target, manifest, skipped=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class _Shards:
    schema: dict[str, pl.DataType]
    counts: dict[str, int]


def _read_curate_stamp(settings: Settings) -> CurateStamp:
    path = settings.curated_dir / "stamp.json"
    try:
        return CurateStamp.model_validate_json(path.read_text())
    except (FileNotFoundError, ValidationError) as error:
        raise StageInputMissingError("Run `fashion-ds curate` first") from error


def _read_manifest(directory: Path) -> Manifest | None:
    path = directory / MANIFEST_NAME
    if not path.exists():
        return None
    try:
        return Manifest.model_validate_json(path.read_text())
    except ValidationError:
        return None


def _build_key(settings: Settings, stamp: CurateStamp, shard_bytes: int) -> str:
    parts = (
        str(EXPORT_FORMAT),
        DATASET_VERSION,
        stamp.key,
        str(shard_bytes),
        str(settings.greyscale),
        str(settings.image_size),
    )
    return hashlib.sha256("|".join(parts).encode()).hexdigest()


def _summary(directory: Path, manifest: Manifest, *, skipped: bool) -> ExportSummary:
    shard_files = [file for file in manifest.files if file.path.startswith("data/")]
    return ExportSummary(
        path=directory,
        shards=len(shard_files),
        rows=sum(file.rows or 0 for file in shard_files),
        bytes=sum(file.bytes for file in manifest.files),
        skipped=skipped,
    )


def _caption() -> pl.Expr:
    traits = pl.concat_str(
        "gender", "base_colour", "article_type", separator=" ", ignore_nulls=True
    )
    return (
        pl.concat_str(pl.col("product_display_name"), traits, separator=": ", ignore_nulls=True)
        .str.strip_chars()
        .alias("caption")
    )


def _shard_frame(kept: pl.DataFrame) -> pl.DataFrame:
    return kept.select(
        pl.col("id").alias("product_id"),
        "split",
        *LABEL_COLUMNS,
        pl.col("product_display_name").alias("name"),
        _caption(),
        "description",
        "style_note",
        "materials_care_desc",
        "size_fit_desc",
        "price",
        "discounted_price",
        "discount_pct",
        "year",
        pl.col("myntra_rating").alias("rating"),
        *IMAGE_INFO_COLUMNS,
        *FLAG_COLUMNS,
    )


def _image_struct(column: str, product_id: str = "product_id") -> pl.Expr:
    return pl.struct(
        pl.col(column).alias("bytes"),
        pl.format("{}.webp", pl.col(product_id)).alias("path"),
    )


def _write_shards(
    settings: Settings, kept: pl.DataFrame, out_dir: Path, shard_bytes: int
) -> _Shards:
    pending: dict[str, list[pl.DataFrame]] = {split.value: [] for split in Split}
    pending_bytes = dict.fromkeys(pending, 0)
    written: dict[str, list[Path]] = {split: [] for split in pending}
    schema: dict[str, pl.DataType] = {}

    def flush(split: str) -> None:
        if not pending[split]:
            return
        frame = pl.concat(pending[split])
        path = out_dir / f"{split}-{len(written[split]):05d}.parquet"
        frame.write_parquet(
            path,
            compression="zstd",
            compression_level=6,
            row_group_size=2048,
        )
        written[split].append(path)
        pending[split] = []
        pending_bytes[split] = 0

    batch_files = sorted(settings.image_batches_dir.glob("batch-*.parquet"))
    image_columns = ["image_webp", "image_grey_webp"] if settings.greyscale else ["image_webp"]
    for path in batch_files:
        images = pl.read_parquet(path, columns=["product_id", *image_columns])
        joined = kept.join(images, on="product_id", how="inner")
        if joined.is_empty():
            continue
        joined = joined.with_columns(image=_image_struct("image_webp")).drop("image_webp")
        if settings.greyscale:
            joined = joined.with_columns(image_grey=_image_struct("image_grey_webp")).drop(
                "image_grey_webp"
            )
        joined = joined.select(
            "product_id",
            "split",
            "image",
            *(["image_grey"] if settings.greyscale else []),
            *[c for c in joined.columns if c not in {"product_id", "split", "image", "image_grey"}],
        )
        schema = dict(joined.schema)
        for (split,), part in joined.partition_by(
            "split", as_dict=True, maintain_order=True
        ).items():
            pending[str(split)].append(part)
            pending_bytes[str(split)] += int(part.estimated_size())
            if pending_bytes[str(split)] >= shard_bytes:
                flush(str(split))
    for split in pending:
        flush(split)

    counts = _rename_shards(written)
    return _Shards(schema=schema, counts=counts)


def _rename_shards(written: dict[str, list[Path]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for split, paths in written.items():
        total = len(paths)
        counts[split] = 0
        for index, path in enumerate(paths):
            final = path.with_name(f"{split}-{index:05d}-of-{total:05d}.parquet")
            path.replace(final)
            counts[split] += pl.scan_parquet(final).select(pl.len()).collect().item()
    return counts


def _write_metadata(settings: Settings, products: pl.DataFrame, out_dir: Path) -> None:
    products.write_parquet(out_dir / "products.parquet", compression="zstd")
    pl.read_parquet(settings.curated_dir / "quarantine.parquet").write_parquet(
        out_dir / "quarantine.parquet", compression="zstd"
    )
    for table in METADATA_TABLES:
        scan_style_table(settings.parse_dir, table).sink_parquet(
            out_dir / f"{table}.parquet", compression="zstd"
        )


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def _hash_files(root: Path) -> tuple[ManifestFile, ...]:
    files: list[ManifestFile] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file() or path.name == MANIFEST_NAME:
            continue
        rows = (
            pl.scan_parquet(path).select(pl.len()).collect().item()
            if path.suffix == ".parquet"
            else None
        )
        files.append(
            ManifestFile(
                path=path.relative_to(root).as_posix(),
                bytes=path.stat().st_size,
                sha256=sha256_of(path),
                rows=rows,
            )
        )
    return tuple(files)


def load_manifest(directory: Path) -> Manifest:
    return Manifest.model_validate(json.loads((directory / MANIFEST_NAME).read_text()))
