from pathlib import Path

import pytest

from fashion_dataset.config import Settings
from fashion_dataset.parse.images_csv import IMAGES_CSV_SCHEMA, images_csv_frame, parse_images_csv
from tests.fixture_data import MISSING_IMAGE_IDS, FixtureInfo


def test_fixture_parses_and_undefined_links_become_null(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    result = parse_images_csv(settings.images_csv)
    assert result.failures == ()
    assert len(result.rows) == len(raw_dataset.product_ids)
    missing = {int(row.id) for row in result.rows if row.link is None}
    assert missing == set(MISSING_IMAGE_IDS)
    assert {row.extension for row in result.rows} == {"jpg"}


def test_unparseable_rows_are_reported(tmp_path: Path) -> None:
    path = tmp_path / "images.csv"
    path.write_text("filename,link\n12.JPG,http://a/b.jpg\nnot-an-id.jpg,http://a/c.jpg\n12.jpg\n")
    result = parse_images_csv(path)
    assert [(int(row.id), row.extension) for row in result.rows] == [(12, "jpg")]
    assert [failure.location for failure in result.failures] == ["line 3", "line 4"]


def test_unexpected_header_raises(tmp_path: Path) -> None:
    path = tmp_path / "images.csv"
    path.write_text("a,b\n")
    with pytest.raises(ValueError, match=r"Unexpected images\.csv header"):
        parse_images_csv(path)


def test_frame_has_the_declared_schema(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    frame = images_csv_frame(parse_images_csv(settings.images_csv).rows)
    assert frame.schema == IMAGES_CSV_SCHEMA
    assert frame["link"].null_count() == len(MISSING_IMAGE_IDS)
