import hashlib
import io
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import polars as pl
from PIL import Image, ImageOps
from pydantic import BaseModel, ConfigDict

from fashion_dataset.types import ProductId

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

IMAGE_SUFFIXES = frozenset({".jpg", ".jpeg", ".png"})
WHITE = (255, 255, 255)
BATCH_KEY_METADATA = "fashion.batch_key"

RESULT_SCHEMA = pl.Schema(
    {
        "product_id": pl.Int64,
        "source_sha256": pl.String,
        "source_bytes": pl.Int64,
        "width": pl.Int64,
        "height": pl.Int64,
        "mean_brightness": pl.Float64,
        "brightness_std": pl.Float64,
        "dhash": pl.String,
        "low_resolution": pl.Boolean,
        "upscaled": pl.Boolean,
        "near_blank": pl.Boolean,
        "image_webp": pl.Binary,
        "image_grey_webp": pl.Binary,
    }
)
ERROR_SCHEMA = pl.Schema({"product_id": pl.Int64, "error": pl.String})


class ImageConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    image_size: int = 384
    webp_quality: int = 90
    low_resolution_min_side: int = 224
    near_blank_max_std: float = 3.0
    greyscale: bool = False

    def digest(self) -> str:
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


@dataclass(frozen=True, slots=True, kw_only=True)
class ImageSource:
    product_id: ProductId
    path: Path


@dataclass(frozen=True, slots=True, kw_only=True)
class ImageResult:
    product_id: ProductId
    source_sha256: str
    source_bytes: int
    width: int
    height: int
    mean_brightness: float
    brightness_std: float
    dhash: str
    low_resolution: bool
    upscaled: bool
    near_blank: bool
    image_webp: bytes
    image_grey_webp: bytes | None


@dataclass(frozen=True, slots=True, kw_only=True)
class ImageError:
    product_id: ProductId
    error: str


type ImageOutcome = ImageResult | ImageError


@dataclass(frozen=True, slots=True, kw_only=True)
class BatchSummary:
    index: int
    processed: int
    errors: int
    skipped: bool


def discover_images(images_dir: Path) -> tuple[ImageSource, ...]:
    sources = [
        ImageSource(product_id=ProductId(int(path.stem)), path=path)
        for path in images_dir.iterdir()
        if path.suffix.lower() in IMAGE_SUFFIXES and path.stem.isdecimal()
    ]
    return tuple(sorted(sources, key=lambda source: source.product_id))


def plan_batches(
    sources: Sequence[ImageSource], batch_size: int
) -> tuple[tuple[ImageSource, ...], ...]:
    return tuple(
        tuple(sources[start : start + batch_size]) for start in range(0, len(sources), batch_size)
    )


def dhash(image: Image.Image) -> str:
    """64-bit difference hash as 16 hex digits; visually near-identical images hash alike."""
    small = image.convert("L").resize((9, 8), Image.Resampling.LANCZOS)
    pixels = np.asarray(small, dtype=np.int16)
    bits = (pixels[:, 1:] > pixels[:, :-1]).flatten()
    return np.packbits(bits).tobytes().hex()


def hamming_distance(left: str, right: str) -> int:
    return (int(left, 16) ^ int(right, 16)).bit_count()


def standardize(image: Image.Image, size: int) -> Image.Image:
    """Fits the image inside a white ``size`` x ``size`` square, preserving its aspect ratio."""
    scale = min(size / image.width, size / image.height)
    # Extreme aspect ratios would round to a zero-pixel side, which Pillow rejects.
    width = max(1, round(image.width * scale))
    height = max(1, round(image.height * scale))
    resized = image.resize((width, height), Image.Resampling.LANCZOS)
    canvas = Image.new("RGB", (size, size), WHITE)
    canvas.paste(resized, ((size - width) // 2, (size - height) // 2))
    return canvas


def encode_webp(image: Image.Image, quality: int) -> bytes:
    buffer = io.BytesIO()
    image.save(buffer, format="WEBP", quality=quality)
    return buffer.getvalue()


def process_image(source: ImageSource, config: ImageConfig) -> ImageOutcome:
    try:
        data = source.path.read_bytes()
        with Image.open(io.BytesIO(data)) as opened:
            opened.load()
            oriented = ImageOps.exif_transpose(opened).convert("RGB")
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError) as error:
        return ImageError(product_id=source.product_id, error=f"{type(error).__name__}: {error}")

    width, height = oriented.size
    scale = min(config.image_size / width, config.image_size / height)
    brightness = np.asarray(oriented.convert("L"), dtype=np.uint8)
    brightness_std = float(brightness.std())
    standardized = standardize(oriented, config.image_size)
    return ImageResult(
        product_id=source.product_id,
        source_sha256=hashlib.sha256(data).hexdigest(),
        source_bytes=len(data),
        width=width,
        height=height,
        mean_brightness=float(brightness.mean()),
        brightness_std=brightness_std,
        dhash=dhash(oriented),
        low_resolution=min(width, height) < config.low_resolution_min_side,
        upscaled=scale > 1.0,
        near_blank=brightness_std < config.near_blank_max_std,
        image_webp=encode_webp(standardized, config.webp_quality),
        image_grey_webp=(
            encode_webp(ImageOps.grayscale(standardized), config.webp_quality)
            if config.greyscale
            else None
        ),
    )


def batch_key(raw_digest: str, config: ImageConfig, sources: Sequence[ImageSource]) -> str:
    ids = ",".join(str(source.product_id) for source in sources)
    return hashlib.sha256(f"{raw_digest}|{config.digest()}|{ids}".encode()).hexdigest()


def batch_path(out_dir: Path, index: int) -> Path:
    return out_dir / f"batch-{index:05d}.parquet"


def errors_path(out_dir: Path, index: int) -> Path:
    return out_dir / "errors" / f"batch-{index:05d}.parquet"


def _is_current(path: Path, key: str) -> bool:
    if not path.exists():
        return False
    try:
        return pl.read_parquet_metadata(path).get(BATCH_KEY_METADATA) == key
    except pl.exceptions.PolarsError, OSError:
        return False


def process_batch(
    sources: Sequence[ImageSource],
    config: ImageConfig,
    out_dir: Path,
    index: int,
    raw_digest: str,
) -> BatchSummary:
    """Processes one batch into ``batch-NNNNN.parquet``. The results file is written last and
    carries a key over the raw data, config and ids, so a matching file means the batch is done."""
    key = batch_key(raw_digest, config, sources)
    results_file = batch_path(out_dir, index)
    if _is_current(results_file, key):
        errors = pl.read_parquet(errors_path(out_dir, index)).height
        return BatchSummary(
            index=index, processed=len(sources) - errors, errors=errors, skipped=True
        )

    outcomes = [process_image(source, config) for source in sources]
    results = [outcome for outcome in outcomes if isinstance(outcome, ImageResult)]
    failures = [outcome for outcome in outcomes if isinstance(outcome, ImageError)]

    errors_path(out_dir, index).parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [{"product_id": failure.product_id, "error": failure.error} for failure in failures],
        schema=ERROR_SCHEMA,
    ).write_parquet(errors_path(out_dir, index))
    temporary = results_file.with_suffix(".tmp")
    pl.DataFrame(
        [
            {
                "product_id": result.product_id,
                "source_sha256": result.source_sha256,
                "source_bytes": result.source_bytes,
                "width": result.width,
                "height": result.height,
                "mean_brightness": result.mean_brightness,
                "brightness_std": result.brightness_std,
                "dhash": result.dhash,
                "low_resolution": result.low_resolution,
                "upscaled": result.upscaled,
                "near_blank": result.near_blank,
                "image_webp": result.image_webp,
                "image_grey_webp": result.image_grey_webp,
            }
            for result in results
        ],
        schema=RESULT_SCHEMA,
    ).write_parquet(temporary, compression="zstd", metadata={BATCH_KEY_METADATA: key})
    temporary.replace(results_file)
    return BatchSummary(index=index, processed=len(results), errors=len(failures), skipped=False)


def remove_stale_batches(out_dir: Path, batch_count: int) -> None:
    for leftover in out_dir.glob("*.tmp"):
        leftover.unlink()
    for path in (*out_dir.glob("batch-*.parquet"), *out_dir.glob("errors/batch-*.parquet")):
        if int(path.stem.removeprefix("batch-")) >= batch_count:
            path.unlink()
