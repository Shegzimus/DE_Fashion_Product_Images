import io
from typing import TYPE_CHECKING

import numpy as np
import polars as pl
from PIL import Image
from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path


class ChannelStats(BaseModel):
    """Per-channel mean and standard deviation of RGB pixels scaled to [0, 1]. Padding counts as
    white pixels, matching what a model sees."""

    model_config = ConfigDict(frozen=True)

    mean: tuple[float, float, float]
    std: tuple[float, float, float]
    images: int


def compute_channel_stats(batch_files: Iterable[Path], product_ids: set[int]) -> ChannelStats:
    total = np.zeros(3, dtype=np.float64)
    total_squares = np.zeros(3, dtype=np.float64)
    pixels = 0
    images = 0
    for path in batch_files:
        frame = pl.read_parquet(path, columns=["product_id", "image_webp"])
        for product_id, data in frame.iter_rows():
            if product_id not in product_ids:
                continue
            with Image.open(io.BytesIO(data)) as decoded:
                array = np.asarray(decoded.convert("RGB"), dtype=np.float64) / 255.0
            total += array.sum(axis=(0, 1))
            total_squares += np.square(array).sum(axis=(0, 1))
            pixels += array.shape[0] * array.shape[1]
            images += 1
    if pixels == 0:
        raise ValueError("No images matched the requested product ids")
    mean = total / pixels
    std = np.sqrt(np.maximum(total_squares / pixels - np.square(mean), 0.0))
    return ChannelStats(
        mean=(float(mean[0]), float(mean[1]), float(mean[2])),
        std=(float(std[0]), float(std[1]), float(std[2])),
        images=images,
    )
