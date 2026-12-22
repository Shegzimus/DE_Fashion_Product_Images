import json
from dataclasses import dataclass
from pathlib import Path

from PIL import Image

PRODUCT_IDS = tuple(range(1001, 1041))
COMMA_NAMES = {
    1010: "Boss Men Perfume, After Shave Balm and Shower Gel Set",
    1020: "Myntra Men's Yes, its all about me White T-shirt",
}
BLANK_SEASON_ID = 1011
NA_USAGE_ID = 1012
BLANK_YEAR_ID = 1013
FLOAT_PRICE_ID = 1014
CORRUPT_IMAGE_ID = 1001
DUPLICATE_IMAGE_IDS = (1002, 1003)
NEAR_WHITE_IMAGE_ID = 1004
TINY_IMAGE_ID = 1005
LARGE_IMAGE_ID = 1006
MISSING_IMAGE_IDS = (1039, 1040)
RARE_IDS = (1037, 1038)

_COMMON_TYPES = (
    ("Men", "Apparel", "Topwear", "Tshirts", "Blue"),
    ("Women", "Apparel", "Topwear", "Tops", "Red"),
    ("Men", "Footwear", "Shoes", "Casual Shoes", "Black"),
    ("Women", "Accessories", "Watches", "Watches", "Silver"),
    ("Unisex", "Apparel", "Bottomwear", "Jeans", "Navy Blue"),
)
_RARE_TYPE = ("Girls", "Sporting Goods", "Sports Equipment", "Skipping Rope", "Green")


@dataclass(frozen=True, slots=True, kw_only=True)
class FixtureInfo:
    product_ids: tuple[int, ...]
    image_count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class Product:
    id: int
    gender: str
    master: str
    sub: str
    article: str
    colour: str
    name: str
    season: str
    year: str
    usage: str


def products() -> list[Product]:
    result: list[Product] = []
    for pid in PRODUCT_IDS:
        gender, master, sub, article, colour = (
            _RARE_TYPE if pid in RARE_IDS else _COMMON_TYPES[pid % len(_COMMON_TYPES)]
        )
        result.append(
            Product(
                id=pid,
                gender=gender,
                master=master,
                sub=sub,
                article=article,
                colour=colour,
                name=COMMA_NAMES.get(pid, f"Brand{pid % 7} {gender} {colour} {article}"),
                season="" if pid == BLANK_SEASON_ID else ("Summer", "Fall", "Winter")[pid % 3],
                year="" if pid == BLANK_YEAR_ID else str(2011 + pid % 6),
                usage="NA" if pid == NA_USAGE_ID else ("Casual", "Sports", "Formal")[pid % 3],
            )
        )
    return result


def style_payload(product: Product) -> dict[str, object]:
    has_image = product.id not in MISSING_IMAGE_IDS
    price = 1299.5 if product.id == FLOAT_PRICE_ID else 999
    url = f"http://assets.example.test/{product.id}"
    images: dict[str, object] = {}
    if has_image:
        images = {
            "default": {"imageType": "default", "imageURL": f"{url}_default.jpg"},
            "search": {"imageType": "search", "imageURL": f"{url}_search.jpg"},
        }
        if product.id % 2 == 0:
            images["front"] = {"imageType": "front", "imageURL": f"{url}_front.jpg"}
        if product.id % 4 == 0:
            images["size_representation"] = f"{url}_size.jpg"
    data: dict[str, object] = {
        "id": product.id,
        "price": price,
        "discountedPrice": 799,
        "styleType": "P",
        "productTypeId": 100 + product.id % 5,
        "articleNumber": f"A{product.id}",
        "visualTag": "",
        "productDisplayName": product.name,
        "variantName": "Variant",
        "myntraRating": product.id % 3,
        "catalogAddDate": 1447910988 + product.id,
        "brandName": f"Brand{product.id % 7}",
        "ageGroup": "Kids-Girls" if product.id in RARE_IDS else "Adults-Unisex",
        "gender": product.gender,
        "baseColour": product.colour,
        "colour1": "NA",
        "colour2": "NA",
        "fashionType": "Fashion",
        "season": product.season,
        "year": product.year,
        "usage": product.usage,
        "vat": 14.5 if product.id % 2 else 5,
        "weight": "0",
        "navigationId": 0,
        "landingPageUrl": f"{product.article}/{product.id}/buy",
        "codEnabled": True,
        "masterCategory": {"id": 1, "typeName": product.master},
        "subCategory": {"id": 2, "typeName": product.sub},
        "articleType": {"id": 3, "typeName": product.article},
        "articleAttributes": {
            "Pattern": "Solid" if product.id % 2 else "Printed",
            "Fabric": "Cotton",
            "Fit": "Regular Fit",
        },
        "productDescriptors": {
            "description": {
                "descriptorType": "html",
                "value": "<p><strong>Wash Care</strong><br />Machine wash<br />Do not bleach</p>",
            },
            "style_note": {"descriptorType": "html", "value": "Pairs well with jeans &amp; boots"},
        },
        "styleImages": images,
        "styleOptions": [
            {
                "id": 1,
                "name": "Size",
                "value": size,
                "skuId": product.id * 10 + index,
                "available": True,
                "inventoryCount": 5,
                "skuAvailabilityDetailMap": {
                    "1": {"availableCount": 3},
                    "2": {"availableCount": 4},
                },
            }
            for index, size in enumerate(("M", "L"))
        ],
    }
    if product.id % 3:
        data["displayCategories"] = "Casual Wear,Sale"
    return {"notification": None, "meta": {}, "data": data}


def _product_photo(size: tuple[int, int], colour: tuple[int, int, int]) -> Image.Image:
    """A coloured block on a white background, like a catalogue photo."""
    width, height = size
    image = Image.new("RGB", size, (255, 255, 255))
    image.paste(colour, (width // 4, height // 4, width * 3 // 4, height * 3 // 4))
    return image


def _image_for(product_id: int) -> Image.Image:
    match product_id:
        case _ if product_id in DUPLICATE_IMAGE_IDS:
            return _product_photo((360, 480), (30, 120, 200))
        case _ if product_id == NEAR_WHITE_IMAGE_ID:
            return Image.new("RGB", (360, 480), (254, 254, 254))
        case _ if product_id == TINY_IMAGE_ID:
            return _product_photo((150, 200), (200, 40, 40))
        case _ if product_id == LARGE_IMAGE_ID:
            return _product_photo((900, 1200), (20, 160, 60))
        case _:
            colour = (
                (product_id * 37) % 200 + 20,
                (product_id * 91) % 200 + 20,
                (product_id * 53) % 200 + 20,
            )
            return _product_photo((360, 480), colour)


def build_raw_dataset(raw_dir: Path) -> FixtureInfo:
    """Writes a small dataset with the same layout and the same defects as the real one."""
    styles_dir = raw_dir / "styles"
    images_dir = raw_dir / "images"
    styles_dir.mkdir(parents=True)
    images_dir.mkdir()

    style_lines = [
        "id,gender,masterCategory,subCategory,articleType,baseColour,season,year,usage,productDisplayName"
    ]
    image_lines = ["filename,link"]
    image_count = 0
    for product in products():
        # The real file does not quote names that contain commas.
        style_lines.append(
            ",".join(
                (
                    str(product.id),
                    product.gender,
                    product.master,
                    product.sub,
                    product.article,
                    product.colour,
                    product.season,
                    product.year,
                    product.usage,
                    product.name,
                )
            )
        )
        (styles_dir / f"{product.id}.json").write_text(json.dumps(style_payload(product)))
        if product.id in MISSING_IMAGE_IDS:
            image_lines.append(f"{product.id}.jpg,undefined")
            continue
        image_lines.append(f"{product.id}.jpg,http://assets.example.test/{product.id}_default.jpg")
        path = images_dir / f"{product.id}.jpg"
        if product.id == CORRUPT_IMAGE_ID:
            path.write_bytes(b"this is not a jpeg")
        else:
            _image_for(product.id).save(path, format="JPEG", quality=90)
        image_count += 1

    (raw_dir / "styles.csv").write_text("\n".join(style_lines) + "\n", encoding="utf-8")
    (raw_dir / "images.csv").write_text("\n".join(image_lines) + "\n", encoding="utf-8")
    return FixtureInfo(product_ids=PRODUCT_IDS, image_count=image_count)
