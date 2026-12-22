import io
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from typing import TYPE_CHECKING

import numpy as np
import polars as pl
from PIL import Image
from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from numpy.typing import NDArray

LEVELS = 256


class ChannelStats(BaseModel):
    """Per-channel mean and standard deviation of RGB pixels scaled to [0, 1]. Padding counts as
    white pixels, matching what a model sees."""

    model_config = ConfigDict(frozen=True)

    mean: tuple[float, float, float]
    std: tuple[float, float, float]
    images: int


def _histograms(path: Path, product_ids: frozenset[int]) -> tuple[NDArray[np.int64], int]:
    counts = np.zeros((3, LEVELS), dtype=np.int64)
    images = 0
    frame = pl.read_parquet(path, columns=["product_id", "image_webp"])
    for product_id, data in frame.iter_rows():
        if product_id not in product_ids:
            continue
        with Image.open(io.BytesIO(data)) as decoded:
            array = np.asarray(decoded.convert("RGB"), dtype=np.uint8)
        for channel in range(3):
            counts[channel] += np.bincount(array[:, :, channel].ravel(), minlength=LEVELS)
        images += 1
    return counts, images


def compute_channel_stats(
    batch_files: Iterable[Path], product_ids: set[int], *, workers: int = 1
) -> ChannelStats:
    """Exact statistics from per-channel pixel histograms, one task per batch file."""
    ids = frozenset(product_ids)
    files = list(batch_files)
    if workers == 1:
        parts = [_histograms(path, ids) for path in files]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            parts = list(pool.map(partial(_histograms, product_ids=ids), files))
    counts = sum((histogram for histogram, _ in parts), np.zeros((3, LEVELS), dtype=np.int64))
    images = sum(count for _, count in parts)
    pixels = int(counts[0].sum())
    if pixels == 0:
        raise ValueError("No images matched the requested product ids")
    values = np.arange(LEVELS, dtype=np.float64) / (LEVELS - 1)
    mean = counts @ values / pixels
    std = np.sqrt(np.maximum(counts @ np.square(values) / pixels - np.square(mean), 0.0))
    return ChannelStats(
        mean=(float(mean[0]), float(mean[1]), float(mean[2])),
        std=(float(std[0]), float(std[1]), float(std[2])),
        images=images,
    )
