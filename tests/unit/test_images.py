import hashlib
import io
from pathlib import Path

import numpy as np
from hypothesis import given
from hypothesis import strategies as st
from PIL import Image

from fashion_dataset.config import Settings
from fashion_dataset.images import (
    ImageConfig,
    ImageError,
    ImageResult,
    ImageSource,
    dhash,
    hamming_distance,
    process_image,
    standardize,
)
from fashion_dataset.types import ProductId
from tests.fixture_data import (
    CORRUPT_IMAGE_ID,
    DUPLICATE_IMAGE_IDS,
    LARGE_IMAGE_ID,
    NEAR_WHITE_IMAGE_ID,
    TINY_IMAGE_ID,
    FixtureInfo,
)

DEFAULT = ImageConfig()


def _source(path: Path, product_id: int = 1) -> ImageSource:
    return ImageSource(product_id=ProductId(product_id), path=path)


def _fixture_source(settings: Settings, product_id: int) -> ImageSource:
    return _source(settings.images_dir / f"{product_id}.jpg", product_id)


def _result(outcome: ImageResult | ImageError) -> ImageResult:
    assert isinstance(outcome, ImageResult), outcome
    return outcome


def _decode(data: bytes) -> Image.Image:
    return Image.open(io.BytesIO(data))


def test_a_normal_image_is_standardized(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    source = _fixture_source(settings, 1007)
    result = _result(process_image(source, ImageConfig(image_size=64)))
    assert (result.width, result.height) == (360, 480)
    assert result.source_sha256 == hashlib.sha256(source.path.read_bytes()).hexdigest()
    assert result.source_bytes == source.path.stat().st_size
    assert not result.low_resolution
    assert not result.upscaled
    assert not result.near_blank
    assert result.image_grey_webp is None
    decoded = _decode(result.image_webp)
    assert decoded.size == (64, 64)
    assert decoded.mode == "RGB"


def _pixel(image: Image.Image, x: int, y: int) -> tuple[int, ...]:
    value = image.getpixel((x, y))
    assert isinstance(value, tuple)
    return value


def test_content_is_centred_with_white_padding_and_the_aspect_ratio_kept(tmp_path: Path) -> None:
    path = tmp_path / "1.jpg"
    Image.new("RGB", (40, 80), (200, 40, 40)).save(path, format="JPEG", quality=95)
    result = _result(process_image(_source(path), ImageConfig(image_size=100)))
    decoded = _decode(result.image_webp).convert("RGB")
    # 40x80 scaled to a height of 100 is 50 wide, so the content spans x = 25..75.
    for x in (5, 20, 94):
        assert min(_pixel(decoded, x, 50)) >= 250
    red, green, blue = _pixel(decoded, 50, 50)
    assert red > 170
    assert max(green, blue) < 80
    assert _pixel(decoded, 30, 50)[1] < 80


def test_small_images_are_flagged_and_upscaled(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    result = _result(process_image(_fixture_source(settings, TINY_IMAGE_ID), DEFAULT))
    assert (result.width, result.height) == (150, 200)
    assert result.low_resolution
    assert result.upscaled


def test_large_images_are_not_flagged(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    result = _result(process_image(_fixture_source(settings, LARGE_IMAGE_ID), DEFAULT))
    assert not result.low_resolution
    assert not result.upscaled


def test_near_white_images_are_flagged_blank(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    result = _result(process_image(_fixture_source(settings, NEAR_WHITE_IMAGE_ID), DEFAULT))
    assert result.near_blank
    assert result.mean_brightness > 250


def test_corrupt_and_missing_files_become_error_outcomes(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    corrupt = process_image(_fixture_source(settings, CORRUPT_IMAGE_ID), DEFAULT)
    assert isinstance(corrupt, ImageError)
    assert corrupt.product_id == CORRUPT_IMAGE_ID
    assert "UnidentifiedImageError" in corrupt.error
    missing = process_image(_source(settings.images_dir / "nope.jpg"), DEFAULT)
    assert isinstance(missing, ImageError)
    assert "FileNotFoundError" in missing.error


def test_duplicate_images_share_a_hash_and_a_fingerprint(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    first, second = (
        _result(process_image(_fixture_source(settings, product_id), DEFAULT))
        for product_id in DUPLICATE_IMAGE_IDS
    )
    assert first.source_sha256 == second.source_sha256
    assert first.dhash == second.dhash


def test_exif_orientation_is_applied(tmp_path: Path) -> None:
    path = tmp_path / "1.jpg"
    exif = Image.Exif()
    exif[0x0112] = 6
    Image.new("RGB", (40, 80), (10, 120, 200)).save(path, format="JPEG", exif=exif)
    result = _result(process_image(_source(path), ImageConfig(image_size=32)))
    assert (result.width, result.height) == (80, 40)


def test_greyscale_variant_is_opt_in(tmp_path: Path) -> None:
    path = tmp_path / "1.jpg"
    Image.new("RGB", (40, 80), (10, 120, 200)).save(path, format="JPEG")
    result = _result(process_image(_source(path), ImageConfig(image_size=32, greyscale=True)))
    assert result.image_grey_webp is not None
    grey = _decode(result.image_grey_webp).convert("RGB")
    assert grey.size == (32, 32)
    # WebP has no single-channel mode, so a grey image is stored with equal channels.
    assert np.ptp(np.asarray(grey, dtype=np.int16), axis=2).max() <= 2


def test_config_digest_tracks_every_setting() -> None:
    digests = {
        ImageConfig().digest(),
        ImageConfig(image_size=128).digest(),
        ImageConfig(webp_quality=80).digest(),
        ImageConfig(greyscale=True).digest(),
    }
    assert len(digests) == 4
    assert ImageConfig().digest() == ImageConfig().digest()


def test_hamming_distance() -> None:
    assert hamming_distance("0" * 16, "0" * 16) == 0
    assert hamming_distance("0" * 16, "f" * 16) == 64
    assert hamming_distance("0f" + "0" * 14, "00" + "0" * 14) == 4


def test_extreme_aspect_ratios_do_not_collapse_to_zero_pixels() -> None:
    for size in ((1, 600), (600, 1)):
        assert standardize(Image.new("RGB", size, (9, 9, 9)), 64).size == (64, 64)


@given(width=st.integers(1, 300), height=st.integers(1, 300))
def test_standardize_always_returns_an_exact_square(width: int, height: int) -> None:
    assert standardize(Image.new("RGB", (width, height), (5, 6, 7)), 32).size == (32, 32)


@given(
    ascending=st.booleans(),
    width=st.integers(36, 160),
    height=st.integers(32, 120),
)
def test_dhash_survives_reencoding(*, ascending: bool, width: int, height: int) -> None:
    ramp = Image.linear_gradient("L").rotate(90 if ascending else -90).resize((width, height))
    original = ramp.convert("RGB")
    png, jpeg = io.BytesIO(), io.BytesIO()
    original.save(png, format="PNG")
    original.save(jpeg, format="JPEG", quality=95)
    expected = dhash(original)
    assert dhash(Image.open(io.BytesIO(png.getvalue()))) == expected
    assert hamming_distance(dhash(Image.open(io.BytesIO(jpeg.getvalue()))), expected) <= 2
