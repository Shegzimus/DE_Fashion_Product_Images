import random
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fashion_dataset.types import Split

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

RATIO_TOLERANCE = 1e-9
RARE_CLASS = "__rare__"
MISSING_CLASS = "__missing__"
DEFAULT_RATIOS: Mapping[Split, float] = {
    Split.TRAIN: 0.8,
    Split.VALIDATION: 0.1,
    Split.TEST: 0.1,
}


@dataclass(frozen=True, slots=True, kw_only=True)
class Group:
    id: int
    class_counts: Mapping[str, int]

    @property
    def size(self) -> int:
        return sum(self.class_counts.values())


def assign_splits(
    groups: Sequence[Group], *, ratios: Mapping[Split, float] = DEFAULT_RATIOS, seed: int
) -> dict[int, Split]:
    """Assigns whole groups to splits, keeping each class close to the target ratios.

    Groups are placed largest first (ties in seeded random order). Each goes to the split where it
    most reduces the squared deviation from that split's per-class target, with each class's
    deviation scaled by the class size so rare classes count as much as common ones.
    """
    if abs(sum(ratios.values()) - 1.0) > RATIO_TOLERANCE:
        raise ValueError(f"Split ratios must sum to 1, got {sum(ratios.values())}")
    class_totals: Counter[str] = Counter()
    for group in groups:
        class_totals.update(group.class_counts)

    ordered = sorted(groups, key=lambda group: group.id)
    random.Random(seed).shuffle(ordered)  # noqa: S311 - reproducibility, not security
    ordered.sort(key=lambda group: group.size, reverse=True)

    total_items = sum(class_totals.values())
    assigned: dict[Split, Counter[str]] = {split: Counter() for split in ratios}
    sizes: dict[Split, int] = dict.fromkeys(ratios, 0)
    result: dict[int, Split] = {}
    for group in ordered:
        best = min(
            ratios,
            key=lambda split: (
                _cost(group, ratios[split], assigned[split], class_totals),
                sizes[split] - ratios[split] * total_items,
            ),
        )
        result[group.id] = best
        assigned[best].update(group.class_counts)
        sizes[best] += group.size
    return result


def _cost(group: Group, ratio: float, assigned: Counter[str], class_totals: Counter[str]) -> float:
    return sum(
        count
        * (2 * (assigned[label] - ratio * class_totals[label]) + count)
        / class_totals[label] ** 2
        for label, count in sorted(group.class_counts.items())
    )


def stratification_classes(article_types: pl.Series, *, min_class_count: int) -> pl.Series:
    """Article types with fewer than ``min_class_count`` items share one bucket, used only to
    spread them across splits; they keep their own label everywhere else."""
    counts = article_types.value_counts()
    rare = {
        label
        for label, count in zip(counts[article_types.name], counts["count"], strict=True)
        if label is not None and count < min_class_count
    }
    return article_types.map_elements(
        lambda label: MISSING_CLASS if label is None else RARE_CLASS if label in rare else label,
        return_dtype=pl.String,
        skip_nulls=False,
    )


def build_split_table(
    kept: pl.DataFrame,
    *,
    seed: int,
    min_class_count: int = 10,
    ratios: Mapping[Split, float] = DEFAULT_RATIOS,
) -> pl.DataFrame:
    """One row per kept product: ``product_id``, ``group_id`` and ``split``. Products whose images
    share a difference hash form a group and are never separated."""
    classes = stratification_classes(kept["article_type"], min_class_count=min_class_count)
    frame = kept.select(
        pl.col("id").alias("product_id"),
        pl.col("id").min().over("dhash").alias("group_id"),
    ).with_columns(classes.alias("stratum"))
    group_counts = frame.group_by("group_id", "stratum").len()
    class_counts: dict[int, dict[str, int]] = {}
    for group_id, stratum, count in group_counts.iter_rows():
        class_counts.setdefault(group_id, {})[stratum] = count
    groups = [Group(id=group_id, class_counts=counts) for group_id, counts in class_counts.items()]
    assignment = assign_splits(groups, ratios=ratios, seed=seed)
    return frame.select(
        "product_id",
        "group_id",
        pl.col("group_id")
        .replace_strict(
            {group_id: split.value for group_id, split in assignment.items()},
            return_dtype=pl.String,
        )
        .alias("split"),
    ).sort("product_id")
