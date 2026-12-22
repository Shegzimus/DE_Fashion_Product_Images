import tempfile
from pathlib import Path

import polars as pl
import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from fashion_dataset.config import Settings
from fashion_dataset.parse.styles_csv import (
    EXPECTED_HEADER,
    STYLES_CSV_SCHEMA,
    parse_styles_csv,
    styles_csv_frame,
)
from tests.fixture_data import (
    BLANK_SEASON_ID,
    BLANK_YEAR_ID,
    COMMA_NAMES,
    NA_USAGE_ID,
    FixtureInfo,
)

HEADER = ",".join(EXPECTED_HEADER)


def _write(path: Path, *lines: str) -> Path:
    path.write_text("\n".join((HEADER, *lines)) + "\n", encoding="utf-8")
    return path


def test_fixture_parses_without_failures(settings: Settings, raw_dataset: FixtureInfo) -> None:
    result = parse_styles_csv(settings.styles_csv)
    assert len(result.rows) == len(raw_dataset.product_ids)
    assert result.failures == ()


def test_unquoted_commas_are_rejoined_into_the_name(
    settings: Settings, raw_dataset: FixtureInfo
) -> None:
    assert raw_dataset
    by_id = {int(row.id): row for row in parse_styles_csv(settings.styles_csv).rows}
    for product_id, name in COMMA_NAMES.items():
        assert by_id[product_id].product_display_name == name
        assert by_id[product_id].csv_repaired
    assert sum(row.csv_repaired for row in by_id.values()) == len(COMMA_NAMES)


def test_blank_and_na_values_become_null(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    by_id = {int(row.id): row for row in parse_styles_csv(settings.styles_csv).rows}
    assert by_id[BLANK_SEASON_ID].season is None
    assert by_id[NA_USAGE_ID].usage is None
    assert by_id[BLANK_YEAR_ID].year is None


def test_malformed_rows_are_reported_not_dropped_silently(tmp_path: Path) -> None:
    path = _write(
        tmp_path / "styles.csv",
        "1,Men,Apparel,Topwear,Tshirts,Blue,Fall,2011,Casual,Good shirt",
        "2,Men,Apparel",
        "x,Men,Apparel,Topwear,Tshirts,Blue,Fall,2011,Casual,Bad id",
    )
    result = parse_styles_csv(path)
    assert [int(row.id) for row in result.rows] == [1]
    assert [failure.location for failure in result.failures] == ["line 3", "line 4"]
    assert "expected 10 fields, got 3" in result.failures[0].error


def test_unexpected_header_raises(tmp_path: Path) -> None:
    path = tmp_path / "styles.csv"
    path.write_text("id,name\n1,x\n")
    with pytest.raises(ValueError, match=r"Unexpected styles\.csv header"):
        parse_styles_csv(path)


def test_frame_has_the_declared_schema(settings: Settings, raw_dataset: FixtureInfo) -> None:
    assert raw_dataset
    frame = styles_csv_frame(parse_styles_csv(settings.styles_csv).rows)
    assert frame.schema == STYLES_CSV_SCHEMA
    assert frame.height == len(raw_dataset.product_ids)
    assert frame.filter(pl.col("csv_repaired")).height == len(COMMA_NAMES)


@given(
    name=st.text(
        alphabet=st.characters(blacklist_categories=("Cc", "Cs"), blacklist_characters='"'),
        min_size=1,
        max_size=60,
    )
)
def test_any_name_survives_the_comma_repair(name: str) -> None:
    assume(name.strip() not in {"", "NA"})
    with tempfile.TemporaryDirectory() as directory:
        path = _write(
            Path(directory) / "styles.csv",
            f"7,Men,Apparel,Topwear,Tshirts,Blue,Fall,2011,Casual,{name}",
        )
        result = parse_styles_csv(path)
    assert result.failures == ()
    (row,) = result.rows
    assert row.product_display_name == name.strip()
    assert row.csv_repaired == ("," in name)
