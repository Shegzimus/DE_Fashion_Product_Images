import io
from pathlib import Path

import polars as pl
import pytest
from PIL import Image

from fashion_dataset.stats import compute_channel_stats


def _png(colour: tuple[int, int, int]) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (4, 4), colour).save(buffer, format="PNG")
    return buffer.getvalue()


def _batch(path: Path, rows: list[tuple[int, tuple[int, int, int]]]) -> Path:
    pl.DataFrame(
        {"product_id": [pid for pid, _ in rows], "image_webp": [_png(c) for _, c in rows]},
        schema={"product_id": pl.Int64, "image_webp": pl.Binary},
    ).write_parquet(path)
    return path


def test_mean_and_std_are_computed_per_channel(tmp_path: Path) -> None:
    first = _batch(tmp_path / "a.parquet", [(1, (255, 0, 0)), (2, (0, 0, 255))])
    stats = compute_channel_stats([first], {1, 2})
    assert stats.images == 2
    assert stats.mean == pytest.approx((0.5, 0.0, 0.5))
    assert stats.std == pytest.approx((0.5, 0.0, 0.5))


def test_only_requested_products_across_batches_are_counted(tmp_path: Path) -> None:
    first = _batch(tmp_path / "a.parquet", [(1, (255, 255, 255)), (2, (0, 0, 0))])
    second = _batch(tmp_path / "b.parquet", [(3, (255, 255, 255))])
    stats = compute_channel_stats([first, second], {1, 3})
    assert stats.images == 2
    assert stats.mean == pytest.approx((1.0, 1.0, 1.0))
    assert stats.std == pytest.approx((0.0, 0.0, 0.0))


def test_no_matching_images_is_an_error(tmp_path: Path) -> None:
    batch = _batch(tmp_path / "a.parquet", [(1, (1, 2, 3))])
    with pytest.raises(ValueError, match="No images matched"):
        compute_channel_stats([batch], {99})


def test_parallel_workers_give_the_same_statistics(tmp_path: Path) -> None:
    first = _batch(tmp_path / "a.parquet", [(1, (255, 0, 10)), (2, (0, 40, 255))])
    second = _batch(tmp_path / "b.parquet", [(3, (90, 90, 90))])
    serial = compute_channel_stats([first, second], {1, 2, 3})
    parallel = compute_channel_stats([first, second], {1, 2, 3}, workers=2)
    assert parallel == serial
