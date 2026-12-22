import csv
from typing import TYPE_CHECKING

import polars as pl
from pydantic import ValidationError

from fashion_dataset.parse.models import ParseFailure, ParseResult, StylesCsvRow

if TYPE_CHECKING:
    from pathlib import Path

EXPECTED_HEADER = (
    "id",
    "gender",
    "masterCategory",
    "subCategory",
    "articleType",
    "baseColour",
    "season",
    "year",
    "usage",
    "productDisplayName",
)

STYLES_CSV_SCHEMA = pl.Schema(
    {
        "id": pl.Int64,
        "gender": pl.String,
        "master_category": pl.String,
        "sub_category": pl.String,
        "article_type": pl.String,
        "base_colour": pl.String,
        "season": pl.String,
        "year": pl.Int64,
        "usage": pl.String,
        "product_display_name": pl.String,
        "csv_repaired": pl.Boolean,
    }
)

_FIELD_NAMES = tuple(name for name in STYLES_CSV_SCHEMA if name != "csv_repaired")


def parse_styles_csv(path: Path) -> ParseResult[StylesCsvRow]:
    rows: list[StylesCsvRow] = []
    failures: list[ParseFailure] = []
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        header = tuple(next(reader, ()))
        if header != EXPECTED_HEADER:
            raise ValueError(f"Unexpected styles.csv header: {header}")
        for fields in reader:
            location = f"line {reader.line_num}"
            row = _row_from_fields(fields)
            if row is None:
                failures.append(
                    ParseFailure(
                        source=path.name,
                        location=location,
                        error=f"expected {len(EXPECTED_HEADER)} fields, got {len(fields)}",
                    )
                )
                continue
            try:
                rows.append(StylesCsvRow.model_validate(row))
            except ValidationError as error:
                failures.append(ParseFailure(source=path.name, location=location, error=str(error)))
    return ParseResult(rows=tuple(rows), failures=tuple(failures))


def _row_from_fields(fields: list[str]) -> dict[str, object] | None:
    width = len(EXPECTED_HEADER)
    if len(fields) < width:
        return None
    repaired = len(fields) > width
    # A few product names contain unquoted commas, which spill into extra columns.
    # The name is the last column, so everything past it belongs to the name.
    name = ",".join(fields[width - 1 :])
    values = [*fields[: width - 1], name]
    return {**dict(zip(_FIELD_NAMES, values, strict=True)), "csv_repaired": repaired}


def styles_csv_frame(rows: tuple[StylesCsvRow, ...]) -> pl.DataFrame:
    return pl.DataFrame([row.model_dump() for row in rows], schema=STYLES_CSV_SCHEMA)
