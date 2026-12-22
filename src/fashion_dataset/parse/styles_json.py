import re
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched, count, repeat
from typing import TYPE_CHECKING

import polars as pl
from pydantic import ValidationError

from fashion_dataset.parse.html_text import html_to_text
from fashion_dataset.parse.models import ParseFailure, StyleFile, StyleJson

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

type Row = dict[str, object]

DESCRIPTOR_KEYS = ("description", "style_note", "materials_care_desc", "size_fit_desc")

PRODUCT_COLUMNS: dict[str, pl.DataType] = {
    "id": pl.Int64(),
    "price": pl.Float64(),
    "discounted_price": pl.Float64(),
    "style_type": pl.String(),
    "product_type_id": pl.Int64(),
    "article_number": pl.String(),
    "visual_tag": pl.String(),
    "product_display_name": pl.String(),
    "variant_name": pl.String(),
    "myntra_rating": pl.Int64(),
    "catalog_added_at": pl.Datetime("us", "UTC"),
    "brand_name": pl.String(),
    "age_group": pl.String(),
    "gender": pl.String(),
    "base_colour": pl.String(),
    "colour1": pl.String(),
    "colour2": pl.String(),
    "fashion_type": pl.String(),
    "season": pl.String(),
    "year": pl.Int64(),
    "usage": pl.String(),
    "vat": pl.Float64(),
    "display_categories": pl.List(pl.String),
    "weight": pl.Float64(),
    "navigation_id": pl.Int64(),
    "landing_page_url": pl.String(),
    "cod_enabled": pl.Boolean(),
    "master_category": pl.String(),
    "sub_category": pl.String(),
    "article_type": pl.String(),
    "description": pl.String(),
    "style_note": pl.String(),
    "materials_care_desc": pl.String(),
    "size_fit_desc": pl.String(),
}

TABLE_SCHEMAS: dict[str, pl.Schema] = {
    "products": pl.Schema(PRODUCT_COLUMNS),
    "attributes": pl.Schema({"product_id": pl.Int64, "name": pl.String, "value": pl.String}),
    "image_urls": pl.Schema({"product_id": pl.Int64, "angle": pl.String, "url": pl.String}),
    "sizes": pl.Schema(
        {
            "product_id": pl.Int64,
            "sku_id": pl.Int64,
            "name": pl.String,
            "value": pl.String,
            "available": pl.Boolean,
            "inventory_count": pl.Int64,
            "available_count": pl.Int64,
        }
    ),
    "raw_json": pl.Schema({"product_id": pl.Int64, "raw_json": pl.String}),
}


@dataclass(frozen=True, slots=True, kw_only=True)
class StyleRows:
    product: Row
    attributes: list[Row]
    image_urls: list[Row]
    sizes: list[Row]
    raw_json: Row


@dataclass(frozen=True, slots=True, kw_only=True)
class ChunkResult:
    chunk_index: int
    product_count: int
    failures: tuple[ParseFailure, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class StyleParseSummary:
    product_count: int
    failures: tuple[ParseFailure, ...]


def flatten_style(style: StyleJson, raw_json: str) -> StyleRows:
    product_id = int(style.id)
    product: Row = {
        "id": product_id,
        "price": style.price,
        "discounted_price": style.discounted_price,
        "style_type": style.style_type,
        "product_type_id": style.product_type_id,
        "article_number": style.article_number,
        "visual_tag": style.visual_tag,
        "product_display_name": style.product_display_name,
        "variant_name": style.variant_name,
        "myntra_rating": style.myntra_rating,
        "catalog_added_at": datetime.fromtimestamp(style.catalog_add_date, tz=UTC),
        "brand_name": style.brand_name,
        "age_group": style.age_group,
        "gender": style.gender,
        "base_colour": style.base_colour,
        "colour1": style.colour1,
        "colour2": style.colour2,
        "fashion_type": style.fashion_type,
        "season": style.season,
        "year": int(style.year) if style.year is not None and style.year.isdigit() else None,
        "usage": style.usage,
        "vat": style.vat,
        "display_categories": _split_categories(style.display_categories),
        "weight": _to_float(style.weight),
        "navigation_id": style.navigation_id,
        "landing_page_url": style.landing_page_url,
        "cod_enabled": style.cod_enabled,
        "master_category": style.master_category.type_name,
        "sub_category": style.sub_category.type_name,
        "article_type": style.article_type.type_name,
        **{key: _descriptor_text(style, key) for key in DESCRIPTOR_KEYS},
    }
    attributes: list[Row] = [
        {"product_id": product_id, "name": name, "value": value}
        for name, value in style.article_attributes.items()
    ]
    image_urls: list[Row] = []
    for angle, image in style.style_images.items():
        url = image if isinstance(image, str) else image.image_url
        if url:
            image_urls.append({"product_id": product_id, "angle": angle, "url": url})
    sizes: list[Row] = [
        {
            "product_id": product_id,
            "sku_id": option.sku_id,
            "name": option.name,
            "value": option.value,
            "available": option.available,
            "inventory_count": option.inventory_count,
            "available_count": sum(
                seller.available_count for seller in option.sku_availability_detail_map.values()
            ),
        }
        for option in style.style_options
    ]
    return StyleRows(
        product=product,
        attributes=attributes,
        image_urls=image_urls,
        sizes=sizes,
        raw_json={"product_id": product_id, "raw_json": raw_json},
    )


def _split_categories(value: str | None) -> list[str]:
    if value is None:
        return []
    return [part.strip() for part in value.split(",") if part.strip()]


def _to_float(value: str | None) -> float | None:
    try:
        return None if value is None else float(value)
    except ValueError:
        return None


def _descriptor_text(style: StyleJson, key: str) -> str | None:
    descriptor = style.product_descriptors.get(key)
    if descriptor is None or descriptor.value is None:
        return None
    return html_to_text(descriptor.value) or None


def parse_style_chunk(paths: Sequence[Path], out_dir: Path, chunk_index: int) -> ChunkResult:
    buffers: dict[str, list[Row]] = {name: [] for name in TABLE_SCHEMAS}
    failures: list[ParseFailure] = []
    for path in paths:
        raw = path.read_text(encoding="utf-8")
        try:
            style = StyleFile.model_validate_json(raw).data
        except ValidationError as error:
            failures.append(ParseFailure(source=path.name, location="$", error=str(error)))
            continue
        rows = flatten_style(style, raw)
        buffers["products"].append(rows.product)
        buffers["attributes"].extend(rows.attributes)
        buffers["image_urls"].extend(rows.image_urls)
        buffers["sizes"].extend(rows.sizes)
        buffers["raw_json"].append(rows.raw_json)

    for name, schema in TABLE_SCHEMAS.items():
        table_dir = out_dir / name
        table_dir.mkdir(parents=True, exist_ok=True)
        frame = pl.DataFrame(buffers[name], schema=schema)
        frame.write_parquet(table_dir / f"part-{chunk_index:05d}.parquet", compression="zstd")
    return ChunkResult(
        chunk_index=chunk_index, product_count=len(buffers["products"]), failures=tuple(failures)
    )


def parse_style_files(
    style_dir: Path, out_dir: Path, *, chunk_size: int, workers: int
) -> StyleParseSummary:
    paths = sorted(style_dir.glob("*.json"))
    chunks = list(batched(paths, chunk_size, strict=False))
    if workers == 1:
        results = [parse_style_chunk(chunk, out_dir, index) for index, chunk in enumerate(chunks)]
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(parse_style_chunk, chunks, repeat(out_dir), count()))
    return StyleParseSummary(
        product_count=sum(result.product_count for result in results),
        failures=tuple(failure for result in results for failure in result.failures),
    )


def scan_style_table(parse_dir: Path, table: str) -> pl.LazyFrame:
    return pl.scan_parquet(parse_dir / "styles_json" / table / "*.parquet")


def attribute_column(name: str) -> str:
    return f"attr_{re.sub(r'[^a-z0-9]+', '_', name.lower()).strip('_')}"


def top_attribute_names(attributes: pl.LazyFrame, top_n: int) -> list[str]:
    counts = (
        attributes.group_by("name")
        .agg(pl.len().alias("n"))
        .sort(["n", "name"], descending=[True, False])
        .head(top_n)
        .collect()
    )
    return counts["name"].to_list()


def pivot_top_attributes(
    products: pl.LazyFrame, attributes: pl.LazyFrame, *, top_n: int = 10
) -> pl.DataFrame:
    names = top_attribute_names(attributes, top_n)
    base = products.collect()
    if not names:
        return base
    wide = (
        attributes.filter(pl.col("name").is_in(names))
        .collect()
        .pivot(on="name", index="product_id", values="value", aggregate_function="first")
        .rename({name: attribute_column(name) for name in names})
    )
    return base.join(wide, left_on="id", right_on="product_id", how="left")
