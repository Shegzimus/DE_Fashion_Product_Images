import csv
import re
from typing import TYPE_CHECKING

import polars as pl
from pydantic import ValidationError

from fashion_dataset.parse.models import ImagesCsvRow, ParseFailure, ParseResult
from fashion_dataset.types import ProductId

if TYPE_CHECKING:
    from pathlib import Path

EXPECTED_HEADER = ("filename", "link")
FILENAME_PATTERN = re.compile(r"(\d+)\.(\w+)")

IMAGES_CSV_SCHEMA = pl.Schema(
    {
        "id": pl.Int64,
        "extension": pl.String,
        "filename": pl.String,
        "link": pl.String,
    }
)


def parse_images_csv(path: Path) -> ParseResult[ImagesCsvRow]:
    rows: list[ImagesCsvRow] = []
    failures: list[ParseFailure] = []
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        header = tuple(next(reader, ()))
        if header != EXPECTED_HEADER:
            raise ValueError(f"Unexpected images.csv header: {header}")
        for fields in reader:
            location = f"line {reader.line_num}"
            match fields:
                case [filename, link] if found := FILENAME_PATTERN.fullmatch(filename):
                    try:
                        rows.append(
                            ImagesCsvRow(
                                id=ProductId(int(found[1])),
                                extension=found[2].lower(),
                                filename=filename,
                                link=_valid_link(link),
                            )
                        )
                    except ValidationError as error:
                        failures.append(
                            ParseFailure(source=path.name, location=location, error=str(error))
                        )
                case _:
                    failures.append(
                        ParseFailure(
                            source=path.name,
                            location=location,
                            error=f"unparseable row: {fields!r}",
                        )
                    )
    return ParseResult(rows=tuple(rows), failures=tuple(failures))


def _valid_link(link: str) -> str | None:
    # 5 rows carry the literal string "undefined" instead of a URL.
    return link if link.startswith(("http://", "https://")) else None


def images_csv_frame(rows: tuple[ImagesCsvRow, ...]) -> pl.DataFrame:
    return pl.DataFrame([row.model_dump() for row in rows], schema=IMAGES_CSV_SCHEMA)
