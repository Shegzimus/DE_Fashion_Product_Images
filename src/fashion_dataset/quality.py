from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import polars as pl
from pydantic import BaseModel, ConfigDict

from fashion_dataset.types import Gender, MasterCategory, QuarantineReason, Season, Usage

if TYPE_CHECKING:
    from enum import StrEnum

type Severity = Literal["error", "warn"]

OVERLAP_FIELDS = (
    "gender",
    "master_category",
    "sub_category",
    "article_type",
    "base_colour",
    "season",
    "usage",
    "year",
    "product_display_name",
)
LABEL_FIELDS = (
    "gender",
    "master_category",
    "sub_category",
    "article_type",
    "base_colour",
    "season",
    "usage",
)
IMAGE_STAT_COLUMNS = (
    "width",
    "height",
    "source_bytes",
    "source_sha256",
    "dhash",
    "mean_brightness",
    "brightness_std",
    "low_resolution",
    "upscaled",
    "near_blank",
)
FLAG_COLUMNS = (
    "csv_repaired",
    "csv_json_disagree",
    "missing_labels",
    "zero_price",
    "low_resolution",
    "upscaled",
    "near_blank",
)
YEAR_RANGE = (1990, 2030)


@dataclass(frozen=True, slots=True, kw_only=True)
class Rule:
    name: str
    severity: Severity
    violation: pl.Expr


def _allowed(column: str, allowed: type[StrEnum]) -> pl.Expr:
    values = [member.value for member in allowed]
    return pl.col(column).is_not_null() & ~pl.col(column).is_in(values)


RULES = (
    Rule(name="price_not_negative", severity="error", violation=pl.col("price") < 0),
    Rule(name="price_positive", severity="warn", violation=pl.col("price") == 0),
    Rule(
        name="discount_not_above_price",
        severity="error",
        violation=pl.col("discounted_price") > pl.col("price"),
    ),
    Rule(
        name="year_in_range",
        severity="warn",
        violation=pl.col("year").is_not_null() & ~pl.col("year").is_between(*YEAR_RANGE),
    ),
    Rule(name="known_gender", severity="warn", violation=_allowed("gender", Gender)),
    Rule(
        name="known_master_category",
        severity="warn",
        violation=_allowed("master_category", MasterCategory),
    ),
    Rule(name="known_season", severity="warn", violation=_allowed("season", Season)),
    Rule(name="known_usage", severity="warn", violation=_allowed("usage", Usage)),
)


class RuleResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    severity: Severity
    violations: int
    example_ids: tuple[int, ...]


class QualityReport(BaseModel):
    model_config = ConfigDict(frozen=True)

    products: int
    kept: int
    ids_only_in_csv: int
    ids_only_in_json: int
    rules: tuple[RuleResult, ...]
    csv_json_disagreements: dict[str, int]
    quarantined: dict[str, int]
    flags: dict[str, int]

    @property
    def failed_errors(self) -> tuple[RuleResult, ...]:
        return tuple(r for r in self.rules if r.severity == "error" and r.violations > 0)


@dataclass(frozen=True, slots=True, kw_only=True)
class CuratedProducts:
    products: pl.DataFrame
    quarantine: pl.DataFrame
    report: QualityReport


def curate_products(
    *,
    products: pl.DataFrame,
    styles_csv: pl.DataFrame,
    images_csv: pl.DataFrame,
    image_stats: pl.DataFrame,
    image_errors: pl.DataFrame,
) -> CuratedProducts:
    """Merges every source into one row per product, then flags problems and quarantines
    products that cannot be used for training."""
    unique_id = _unique_id_result(products)
    products = products.unique(subset="id", keep="first", maintain_order=True)
    styles_csv = styles_csv.unique(subset="id", keep="first", maintain_order=True)
    images_csv = images_csv.unique(subset="id", keep="first", maintain_order=True)
    image_stats = image_stats.unique(subset="product_id", keep="first", maintain_order=True)
    image_errors = image_errors.unique(subset="product_id", keep="first", maintain_order=True)
    csv_side = styles_csv.select(
        "id",
        pl.lit(value=True).alias("in_csv"),
        "csv_repaired",
        *(pl.col(field).alias(f"{field}_csv") for field in OVERLAP_FIELDS),
    )
    joined = (
        products.join(csv_side, on="id", how="left")
        .with_columns(pl.col("in_csv").fill_null(value=False))
        .join(
            images_csv.select("id", pl.col("link").alias("image_link")),
            on="id",
            how="left",
        )
        .join(
            image_stats.select("product_id", *IMAGE_STAT_COLUMNS, pl.lit(value=True).alias("_ok")),
            left_on="id",
            right_on="product_id",
            how="left",
        )
        .join(
            image_errors.select(
                "product_id", pl.col("error").alias("image_error"), pl.lit(value=True).alias("_bad")
            ),
            left_on="id",
            right_on="product_id",
            how="left",
        )
    )

    disagreements = {
        field: pl.col("in_csv") & pl.col(field).ne_missing(pl.col(f"{field}_csv"))
        for field in OVERLAP_FIELDS
    }
    frame = (
        joined.with_columns(
            pl.any_horizontal(*disagreements.values()).alias("csv_json_disagree"),
            *(pl.coalesce(field, f"{field}_csv").alias(field) for field in OVERLAP_FIELDS),
        )
        .with_columns(
            pl.col("csv_repaired").fill_null(value=False),
            pl.any_horizontal(*(pl.col(field).is_null() for field in LABEL_FIELDS)).alias(
                "missing_labels"
            ),
            (pl.col("price") <= 0).alias("zero_price"),
            pl.when(pl.col("price") > 0)
            .then((pl.col("price") - pl.col("discounted_price")) / pl.col("price") * 100)
            .alias("discount_pct"),
            pl.col("_ok").fill_null(value=False).alias("has_image"),
            pl.col("source_sha256").is_not_null().alias("_has_stats"),
        )
        .with_columns(
            pl.len().over("source_sha256").alias("_group_size"),
            pl.col("id").min().over("source_sha256").alias("_first_id"),
            pl.col("article_type").drop_nulls().n_unique().over("source_sha256").alias("_labels"),
        )
        .with_columns(
            pl.when(pl.col("_has_stats") & (pl.col("_group_size") > 1))
            .then(pl.col("_first_id"))
            .alias("identical_image_group"),
            pl.when(pl.col("_has_stats") & (pl.col("_first_id") != pl.col("id")))
            .then(pl.col("_first_id"))
            .alias("duplicate_of"),
            (pl.col("_has_stats") & (pl.col("_group_size") > 1) & (pl.col("_labels") > 1)).alias(
                "_conflicting"
            ),
        )
        .with_columns(
            pl.when(pl.col("image_error").is_not_null())
            .then(pl.lit(QuarantineReason.UNREADABLE_IMAGE.value))
            .when(~pl.col("has_image"))
            .then(pl.lit(QuarantineReason.NO_IMAGE.value))
            .when(pl.col("_conflicting"))
            .then(pl.lit(QuarantineReason.CONFLICTING_DUPLICATE.value))
            .when(pl.col("duplicate_of").is_not_null())
            .then(pl.lit(QuarantineReason.DUPLICATE_IMAGE.value))
            .alias("quarantine_reason")
        )
        .drop(
            "_ok",
            "_bad",
            "_has_stats",
            "_first_id",
            "_group_size",
            "_labels",
            "_conflicting",
            *(f"{f}_csv" for f in OVERLAP_FIELDS),
        )
        .sort("id")
    )

    quarantine = frame.filter(pl.col("quarantine_reason").is_not_null()).select(
        pl.col("id").alias("product_id"),
        pl.col("quarantine_reason").alias("reason"),
        pl.coalesce(pl.col("image_error"), pl.col("identical_image_group").cast(pl.String)).alias(
            "detail"
        ),
    )
    report = _report(
        frame=frame,
        styles_csv=styles_csv,
        products=products,
        unique_id=unique_id,
        disagreement_counts={
            field: joined.filter(expr).height for field, expr in disagreements.items()
        },
    )
    return CuratedProducts(products=frame, quarantine=quarantine, report=report)


def _unique_id_result(products: pl.DataFrame) -> RuleResult:
    duplicated = products.filter(pl.col("id").is_duplicated())
    return RuleResult(
        name="unique_id",
        severity="error",
        violations=duplicated.height,
        example_ids=tuple(duplicated["id"].unique(maintain_order=True).head(5).to_list()),
    )


def _report(
    *,
    frame: pl.DataFrame,
    styles_csv: pl.DataFrame,
    products: pl.DataFrame,
    unique_id: RuleResult,
    disagreement_counts: dict[str, int],
) -> QualityReport:
    rules = (
        unique_id,
        *(
            RuleResult(
                name=rule.name,
                severity=rule.severity,
                violations=(violating := frame.filter(rule.violation)).height,
                example_ids=tuple(violating["id"].head(5).to_list()),
            )
            for rule in RULES
        ),
    )
    reasons = frame["quarantine_reason"].drop_nulls().value_counts()
    return QualityReport(
        products=frame.height,
        kept=frame.filter(pl.col("quarantine_reason").is_null()).height,
        ids_only_in_csv=styles_csv.join(products, on="id", how="anti").height,
        ids_only_in_json=products.join(styles_csv, on="id", how="anti").height,
        rules=rules,
        csv_json_disagreements=disagreement_counts,
        quarantined=dict(zip(reasons["quarantine_reason"], reasons["count"], strict=True)),
        flags={column: int(frame[column].sum()) for column in FLAG_COLUMNS},
    )
