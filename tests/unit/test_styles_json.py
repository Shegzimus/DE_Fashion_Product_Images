import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from fashion_dataset.config import Settings
from fashion_dataset.parse.models import StyleFile
from fashion_dataset.parse.styles_json import (
    TABLE_SCHEMAS,
    StyleRows,
    attribute_column,
    flatten_style,
    parse_style_chunk,
    parse_style_files,
    pivot_top_attributes,
    scan_style_table,
    top_attribute_names,
)
from tests.fixture_data import (
    BLANK_YEAR_ID,
    FLOAT_PRICE_ID,
    MISSING_IMAGE_IDS,
    FixtureInfo,
    products,
    style_payload,
)


def _flatten(product_id: int) -> StyleRows:
    product = next(p for p in products() if p.id == product_id)
    raw = json.dumps(style_payload(product))
    return flatten_style(StyleFile.model_validate_json(raw).data, raw)


def test_flatten_core_fields() -> None:
    rows = _flatten(1004)
    assert rows.product["id"] == 1004
    assert rows.product["catalog_added_at"] == datetime.fromtimestamp(1447910988 + 1004, tz=UTC)
    assert rows.product["master_category"] == "Apparel"
    assert rows.product["colour1"] is None
    assert rows.product["weight"] == 0.0
    assert rows.product["display_categories"] == ["Casual Wear", "Sale"]


def test_float_price_and_blank_year_are_handled() -> None:
    assert _flatten(FLOAT_PRICE_ID).product["price"] == 1299.5
    assert _flatten(BLANK_YEAR_ID).product["year"] is None


def test_missing_display_categories_become_an_empty_list() -> None:
    assert _flatten(1005).product["display_categories"] == []


def test_html_descriptors_become_text() -> None:
    product = _flatten(1004).product
    assert product["description"] == "Wash Care\nMachine wash\nDo not bleach"
    assert product["style_note"] == "Pairs well with jeans & boots"
    assert product["materials_care_desc"] is None


def test_image_urls_include_string_valued_angles() -> None:
    angles = {row["angle"] for row in _flatten(1004).image_urls}
    assert angles == {"default", "search", "front", "size_representation"}
    assert _flatten(MISSING_IMAGE_IDS[0]).image_urls == []


def test_sizes_sum_availability_across_sellers() -> None:
    sizes = _flatten(1004).sizes
    assert [row["value"] for row in sizes] == ["M", "L"]
    assert {row["available_count"] for row in sizes} == {7}


def test_chunk_writes_every_table_with_its_schema(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    paths = sorted(settings.styles_dir.glob("*.json"))
    result = parse_style_chunk(paths, tmp_path / "out", 3)
    assert result.product_count == len(raw_dataset.product_ids)
    assert result.failures == ()
    for name, schema in TABLE_SCHEMAS.items():
        frame = pl.read_parquet(tmp_path / "out" / name / "part-00003.parquet")
        assert frame.schema == schema


def test_invalid_files_are_reported_and_skipped(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    assert raw_dataset
    (settings.styles_dir / "9999.json").write_text("{not json")
    (settings.styles_dir / "9998.json").write_text(json.dumps({"data": {"id": "abc"}}))
    result = parse_style_chunk(sorted(settings.styles_dir.glob("*.json")), tmp_path / "out", 0)
    assert result.product_count == len(raw_dataset.product_ids)
    assert sorted(failure.source for failure in result.failures) == ["9998.json", "9999.json"]


def test_parallel_and_sequential_parsing_agree(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    sequential = parse_style_files(settings.styles_dir, tmp_path / "seq", chunk_size=15, workers=1)
    parallel = parse_style_files(settings.styles_dir, tmp_path / "par", chunk_size=15, workers=2)
    assert sequential.product_count == parallel.product_count == len(raw_dataset.product_ids)
    for name in TABLE_SCHEMAS:
        left = pl.read_parquet(tmp_path / "seq" / name / "*.parquet")
        right = pl.read_parquet(tmp_path / "par" / name / "*.parquet")
        assert left.sort(left.columns).equals(right.sort(right.columns))


def test_attribute_column_names_are_slugified() -> None:
    assert attribute_column("Body or Garment Size") == "attr_body_or_garment_size"
    assert attribute_column("Fabric 2") == "attr_fabric_2"


def test_top_attributes_are_ranked_by_frequency_then_name() -> None:
    attributes = pl.LazyFrame(
        {
            "product_id": [1, 2, 3, 1, 2, 1],
            "name": ["Fit", "Fit", "Fit", "Pattern", "Pattern", "Neck"],
            "value": ["a", "b", "c", "d", "e", "f"],
        }
    )
    assert top_attribute_names(attributes, 2) == ["Fit", "Pattern"]
    assert top_attribute_names(attributes, 10) == ["Fit", "Pattern", "Neck"]


def test_pivot_adds_wide_columns_without_changing_row_count(
    settings: Settings, raw_dataset: FixtureInfo, tmp_path: Path
) -> None:
    out = tmp_path / "parse" / "styles_json"
    parse_style_files(settings.styles_dir, out, chunk_size=15, workers=1)
    products_lazy = scan_style_table(tmp_path / "parse", "products")
    attributes = scan_style_table(tmp_path / "parse", "attributes")
    wide = pivot_top_attributes(products_lazy, attributes, top_n=2)
    assert wide.height == len(raw_dataset.product_ids)
    assert {"attr_fabric", "attr_fit"} <= set(wide.columns)
    assert wide["attr_fabric"].drop_nulls().unique().to_list() == ["Cotton"]


def test_pivot_with_no_attributes_returns_products_unchanged() -> None:
    products_lazy = pl.LazyFrame({"id": [1, 2]})
    empty = pl.LazyFrame(schema={"product_id": pl.Int64, "name": pl.String, "value": pl.String})
    assert pivot_top_attributes(products_lazy, empty).columns == ["id"]
