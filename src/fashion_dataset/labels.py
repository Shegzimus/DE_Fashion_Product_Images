from typing import TYPE_CHECKING

import polars as pl
from pydantic import BaseModel, ConfigDict

from fashion_dataset.types import Split

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

LABEL_TARGETS = (
    "gender",
    "master_category",
    "sub_category",
    "article_type",
    "base_colour",
    "season",
    "usage",
    "age_group",
)
IGNORE_INDEX = -1


class LabelMap(BaseModel):
    """Classes seen at least ``min_train_count`` times in the training split, in alphabetical
    order. Anything else (missing, rare or unseen) maps to ``IGNORE_INDEX``."""

    model_config = ConfigDict(frozen=True)

    classes: tuple[str, ...]
    train_counts: tuple[int, ...]
    class_weights: tuple[float, ...]
    ignored_train_items: int


def build_label_maps(
    frame: pl.DataFrame, *, targets: Sequence[str] = LABEL_TARGETS, min_train_count: int = 5
) -> dict[str, LabelMap]:
    train = frame.filter(pl.col("split") == Split.TRAIN.value)
    maps: dict[str, LabelMap] = {}
    for target in targets:
        counts = (
            train.filter(pl.col(target).is_not_null())
            .group_by(target)
            .len()
            .filter(pl.col("len") >= min_train_count)
            .sort(target)
        )
        classes = tuple(counts[target].to_list())
        train_counts = tuple(counts["len"].to_list())
        labelled = sum(train_counts)
        maps[target] = LabelMap(
            classes=classes,
            train_counts=train_counts,
            class_weights=tuple(labelled / (len(classes) * count) for count in train_counts),
            ignored_train_items=train.height - labelled,
        )
    return maps


def add_label_indices(frame: pl.DataFrame, maps: Mapping[str, LabelMap]) -> pl.DataFrame:
    return frame.with_columns(
        pl.col(target)
        .replace_strict(
            {label: index for index, label in enumerate(label_map.classes)},
            default=IGNORE_INDEX,
            return_dtype=pl.Int64,
        )
        .fill_null(IGNORE_INDEX)
        .alias(f"{target}_idx")
        for target, label_map in maps.items()
    )
