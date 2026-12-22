from dataclasses import dataclass
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field
from pydantic.alias_generators import to_camel

from fashion_dataset.types import ProductId

MISSING_MARKERS = frozenset({"", "NA"})


def blank_to_none(value: object) -> object:
    """The source data spells a missing value as an empty string or the literal ``NA``."""
    if isinstance(value, str):
        stripped = value.strip()
        return None if stripped in MISSING_MARKERS else stripped
    return value


type NullableText = Annotated[str | None, BeforeValidator(blank_to_none)]
type NullableInt = Annotated[int | None, BeforeValidator(blank_to_none)]


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseFailure:
    source: str
    location: str
    error: str


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseResult[T]:
    rows: tuple[T, ...]
    failures: tuple[ParseFailure, ...]


class CsvRowModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore")


class StylesCsvRow(CsvRowModel):
    id: ProductId
    gender: NullableText
    master_category: NullableText
    sub_category: NullableText
    article_type: NullableText
    base_colour: NullableText
    season: NullableText
    year: NullableInt
    usage: NullableText
    product_display_name: NullableText
    csv_repaired: bool = False


class ImagesCsvRow(CsvRowModel):
    id: ProductId
    extension: str
    filename: str
    link: str | None


class JsonModel(BaseModel):
    model_config = ConfigDict(
        frozen=True, extra="ignore", alias_generator=to_camel, populate_by_name=True
    )


class TypeRef(JsonModel):
    type_name: str


class Descriptor(JsonModel):
    value: str | None = None


class StyleImage(JsonModel):
    image_url: Annotated[str | None, Field(alias="imageURL")] = None


class Availability(JsonModel):
    available_count: int = 0


class StyleOption(JsonModel):
    sku_id: int
    name: str
    value: str
    available: bool
    inventory_count: int
    sku_availability_detail_map: dict[str, Availability] = Field(default_factory=dict)


class StyleJson(JsonModel):
    id: ProductId
    price: float
    discounted_price: float
    style_type: str
    product_type_id: int
    article_number: str
    visual_tag: NullableText
    product_display_name: NullableText
    variant_name: NullableText
    myntra_rating: int
    catalog_add_date: int
    brand_name: NullableText
    age_group: NullableText
    gender: NullableText
    base_colour: NullableText
    colour1: NullableText
    colour2: NullableText
    fashion_type: NullableText
    season: NullableText
    year: NullableText
    usage: NullableText
    vat: float
    display_categories: NullableText = None
    weight: NullableText
    navigation_id: int
    landing_page_url: str
    cod_enabled: bool
    master_category: TypeRef
    sub_category: TypeRef
    article_type: TypeRef
    article_attributes: dict[str, str]
    product_descriptors: dict[str, Descriptor]
    style_images: dict[str, StyleImage | str]
    style_options: tuple[StyleOption, ...]


class StyleFile(JsonModel):
    data: StyleJson
