from collections.abc import Mapping, Sequence

import polars as pl

from fashion_dataset.quality import (
    IMAGE_STAT_COLUMNS,
    OVERLAP_FIELDS,
    CuratedProducts,
    curate_products,
)

LABELS: dict[str, object] = {
    "gender": "Men",
    "master_category": "Apparel",
    "sub_category": "Topwear",
    "article_type": "Tshirts",
    "base_colour": "Blue",
    "season": "Fall",
    "year": 2012,
    "usage": "Casual",
    "product_display_name": "Shirt",
}
PRODUCT_SCHEMA = {
    "id": pl.Int64,
    "price": pl.Float64,
    "discounted_price": pl.Float64,
    "gender": pl.String,
    "master_category": pl.String,
    "sub_category": pl.String,
    "article_type": pl.String,
    "base_colour": pl.String,
    "season": pl.String,
    "year": pl.Int64,
    "usage": pl.String,
    "product_display_name": pl.String,
}
STATS_SCHEMA = {
    "product_id": pl.Int64,
    "width": pl.Int64,
    "height": pl.Int64,
    "source_bytes": pl.Int64,
    "source_sha256": pl.String,
    "dhash": pl.String,
    "mean_brightness": pl.Float64,
    "brightness_std": pl.Float64,
    "low_resolution": pl.Boolean,
    "upscaled": pl.Boolean,
    "near_blank": pl.Boolean,
}


def _product(product_id: int, **overrides: object) -> dict[str, object]:
    return {
        "id": product_id,
        "price": 100.0,
        "discounted_price": 80.0,
        **LABELS,
        **overrides,
    }


def _stats(product_id: int, sha: str | None = None, **overrides: object) -> dict[str, object]:
    return {
        "product_id": product_id,
        "width": 1080,
        "height": 1440,
        "source_bytes": 5000,
        "source_sha256": sha or f"sha-{product_id}",
        "dhash": f"{product_id:016x}",
        "mean_brightness": 180.0,
        "brightness_std": 40.0,
        "low_resolution": False,
        "upscaled": False,
        "near_blank": False,
        **overrides,
    }


def _curate(
    products: Sequence[Mapping[str, object]],
    *,
    csv: Sequence[Mapping[str, object]] | None = None,
    stats: Sequence[Mapping[str, object]] | None = None,
    errors: Sequence[Mapping[str, object]] | None = None,
) -> CuratedProducts:
    ids = [int(str(p["id"])) for p in products]
    csv_rows = csv if csv is not None else [{**_product(i), "csv_repaired": False} for i in ids]
    csv_frame = pl.DataFrame(
        [
            {field: row[field] for field in ("id", "csv_repaired", *OVERLAP_FIELDS)}
            for row in csv_rows
        ],
        schema={**PRODUCT_SCHEMA, "csv_repaired": pl.Boolean} if csv_rows else None,
    ).select("id", "csv_repaired", *OVERLAP_FIELDS)
    stats_rows = stats if stats is not None else [_stats(i) for i in ids]
    return curate_products(
        products=pl.DataFrame(products, schema=PRODUCT_SCHEMA),
        styles_csv=csv_frame,
        images_csv=pl.DataFrame(
            {"id": ids, "link": ["http://x"] * len(ids)}, schema={"id": pl.Int64, "link": pl.String}
        ),
        image_stats=pl.DataFrame(stats_rows, schema=STATS_SCHEMA),
        image_errors=pl.DataFrame(
            errors or [], schema={"product_id": pl.Int64, "error": pl.String}
        ),
    )


def _violations(curated: CuratedProducts) -> dict[str, int]:
    return {rule.name: rule.violations for rule in curated.report.rules if rule.violations}


def test_clean_data_has_no_violations_or_quarantine() -> None:
    curated = _curate([_product(1), _product(2)])
    report = curated.report
    assert (report.products, report.kept) == (2, 2)
    assert _violations(curated) == {}
    assert report.quarantined == {}
    assert curated.quarantine.height == 0
    assert curated.products["discount_pct"].to_list() == [20.0, 20.0]
    assert not report.failed_errors
    assert all(count == 0 for count in report.flags.values())


def test_rule_violations_are_counted_with_severity_and_examples() -> None:
    curated = _curate(
        [
            _product(1, price=-5.0, discounted_price=-5.0),
            _product(2, price=0.0, discounted_price=0.0),
            _product(3, discounted_price=150.0),
            _product(4, year=1985),
            _product(5, gender="Robots"),
            _product(6, master_category="Cars", season="Monsoon", usage="Home"),
        ]
    )
    assert _violations(curated) == {
        "price_not_negative": 1,
        "price_positive": 1,
        "discount_not_above_price": 1,
        "year_in_range": 1,
        "known_gender": 1,
        "known_master_category": 1,
        "known_season": 1,
        "known_usage": 1,
    }
    severity = {rule.name: rule.severity for rule in curated.report.rules}
    assert severity["price_not_negative"] == "error"
    assert severity["price_positive"] == "warn"
    assert {rule.name for rule in curated.report.failed_errors} == {
        "price_not_negative",
        "discount_not_above_price",
    }
    example = next(r for r in curated.report.rules if r.name == "year_in_range")
    assert example.example_ids == (4,)
    assert curated.report.flags["zero_price"] == 2


def test_duplicate_ids_are_an_error() -> None:
    curated = _curate([_product(1), _product(1), _product(2)])
    assert _violations(curated) == {"unique_id": 2}
    assert curated.report.rules[0].example_ids == (1,)
    assert {rule.name for rule in curated.report.failed_errors} == {"unique_id"}
    assert curated.products["id"].to_list() == [1, 2]


def test_csv_and_json_disagreements_are_counted_and_gaps_are_filled() -> None:
    csv = [
        {**_product(1, gender="Women"), "csv_repaired": True},
        {**_product(2, season=None), "csv_repaired": False},
    ]
    products = [_product(1), _product(2, season="Winter"), _product(3)]
    curated = _curate(products, csv=csv)
    report = curated.report
    assert report.csv_json_disagreements["gender"] == 1
    assert report.csv_json_disagreements["season"] == 1
    assert report.csv_json_disagreements["usage"] == 0
    rows = {row["id"]: row for row in curated.products.iter_rows(named=True)}
    assert rows[1]["csv_json_disagree"] is True
    assert rows[1]["gender"] == "Men"
    assert rows[1]["csv_repaired"] is True
    assert rows[3]["csv_json_disagree"] is False
    assert rows[3]["csv_repaired"] is False
    assert report.flags["csv_json_disagree"] == 2
    assert report.flags["csv_repaired"] == 1


def test_a_gap_in_the_json_is_filled_from_the_csv() -> None:
    curated = _curate([_product(1, usage=None)], csv=[{**_product(1), "csv_repaired": False}])
    assert curated.products["usage"].to_list() == ["Casual"]
    assert curated.report.csv_json_disagreements["usage"] == 1


def test_ids_present_in_only_one_source_are_reported() -> None:
    csv = [{**_product(1), "csv_repaired": False}, {**_product(9), "csv_repaired": False}]
    curated = _curate([_product(1), _product(2)], csv=csv)
    assert curated.report.ids_only_in_csv == 1
    assert curated.report.ids_only_in_json == 1
    assert curated.products.height == 2


def test_missing_labels_are_flagged_not_quarantined() -> None:
    csv = [{**_product(1, base_colour=None), "csv_repaired": False}]
    curated = _curate([_product(1, base_colour=None)], csv=csv)
    assert curated.products["missing_labels"].to_list() == [True]
    assert curated.report.kept == 1


def test_quarantine_reasons_and_details() -> None:
    products = [_product(i) for i in (1, 2, 3, 4, 5, 6)]
    stats = [
        _stats(1, sha="same"),
        _stats(2, sha="same"),
        _stats(3, sha="same"),
        _stats(4),
    ]
    errors = [{"product_id": 5, "error": "UnidentifiedImageError: bad"}]
    curated = _curate(products, stats=stats, errors=errors)
    quarantine = {row["product_id"]: row for row in curated.quarantine.iter_rows(named=True)}
    assert set(quarantine) == {2, 3, 5, 6}
    assert (quarantine[2]["reason"], quarantine[2]["detail"]) == ("duplicate_image", "1")
    assert (quarantine[3]["reason"], quarantine[3]["detail"]) == ("duplicate_image", "1")
    assert quarantine[5]["reason"] == "unreadable_image"
    assert quarantine[5]["detail"] == "UnidentifiedImageError: bad"
    assert (quarantine[6]["reason"], quarantine[6]["detail"]) == ("no_image", None)
    assert curated.report.quarantined == {
        "duplicate_image": 2,
        "unreadable_image": 1,
        "no_image": 1,
    }
    assert curated.report.kept == 2


def test_identical_images_with_conflicting_labels_are_all_quarantined() -> None:
    products = [
        _product(1, article_type="Shirts"),
        _product(2, article_type="Watches"),
        _product(3, article_type="Shirts"),
        _product(4, article_type="Shirts"),
    ]
    stats = [_stats(1, sha="a"), _stats(2, sha="a"), _stats(3, sha="b"), _stats(4, sha="b")]
    curated = _curate(products, stats=stats)
    quarantine = {row["product_id"]: row for row in curated.quarantine.iter_rows(named=True)}
    assert {i: row["reason"] for i, row in quarantine.items()} == {
        1: "conflicting_duplicate",
        2: "conflicting_duplicate",
        4: "duplicate_image",
    }
    assert quarantine[2]["detail"] == "1"
    assert curated.report.quarantined == {"conflicting_duplicate": 2, "duplicate_image": 1}


def test_image_flags_are_carried_and_counted() -> None:
    stats = [_stats(1, low_resolution=True, upscaled=True), _stats(2, near_blank=True)]
    curated = _curate([_product(1), _product(2)], stats=stats)
    flags = curated.report.flags
    assert (flags["low_resolution"], flags["upscaled"], flags["near_blank"]) == (1, 1, 1)
    assert set(IMAGE_STAT_COLUMNS) <= set(curated.products.columns)
