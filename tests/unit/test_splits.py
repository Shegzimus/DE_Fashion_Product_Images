import random
from collections import Counter

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fashion_dataset.splits import (
    MISSING_CLASS,
    RARE_CLASS,
    Group,
    assign_splits,
    build_split_table,
    stratification_classes,
)
from fashion_dataset.types import Split


def _groups(sizes: list[int], labels: list[str]) -> list[Group]:
    return [
        Group(id=index, class_counts={labels[index % len(labels)]: size})
        for index, size in enumerate(sizes)
    ]


def test_assignment_is_deterministic_and_seed_dependent() -> None:
    groups = _groups([1] * 200, ["a", "b", "c"])
    first = assign_splits(groups, seed=1)
    assert assign_splits(groups, seed=1) == first
    assert assign_splits(groups, seed=2) != first


@given(st.randoms(use_true_random=False))
def test_assignment_does_not_depend_on_group_order(rng: random.Random) -> None:
    groups = _groups([1, 3, 2, 5, 1, 1, 4, 2, 2, 7] * 20, ["a", "b", "c", "d"])
    shuffled = list(groups)
    rng.shuffle(shuffled)
    assert assign_splits(shuffled, seed=3) == assign_splits(groups, seed=3)


def test_every_group_gets_exactly_one_split() -> None:
    groups = _groups([3, 1, 2, 5, 1, 1, 4], ["a", "b"])
    assert set(assign_splits(groups, seed=0)) == {group.id for group in groups}


def test_ratios_must_sum_to_one() -> None:
    with pytest.raises(ValueError, match="sum to 1"):
        assign_splits(_groups([1], ["a"]), ratios={Split.TRAIN: 0.5, Split.TEST: 0.4}, seed=0)


def test_each_class_is_spread_across_splits() -> None:
    labels = ["common"] * 700 + ["medium"] * 250 + ["rare"] * 50
    groups = [Group(id=index, class_counts={label: 1}) for index, label in enumerate(labels)]
    assignment = assign_splits(groups, seed=3)
    for label, total in (("common", 700), ("medium", 250), ("rare", 50)):
        per_split = Counter(assignment[group.id] for group in groups if label in group.class_counts)
        assert abs(per_split[Split.TRAIN] / total - 0.8) < 0.03
        assert abs(per_split[Split.VALIDATION] / total - 0.1) < 0.03
        assert abs(per_split[Split.TEST] / total - 0.1) < 0.03


@given(
    sizes=st.lists(st.integers(1, 4), min_size=300, max_size=500),
    labels=st.lists(st.sampled_from("abcdef"), min_size=1, max_size=6, unique=True),
    seed=st.integers(0, 10_000),
)
def test_split_sizes_track_the_ratios_for_any_layout(
    sizes: list[int], labels: list[str], seed: int
) -> None:
    groups = _groups(sizes, labels)
    assignment = assign_splits(groups, seed=seed)
    total = sum(sizes)
    share = Counter[Split]()
    for group in groups:
        share[assignment[group.id]] += group.size
    assert abs(share[Split.TRAIN] / total - 0.8) < 0.05
    assert abs(share[Split.VALIDATION] / total - 0.1) < 0.05
    assert abs(share[Split.TEST] / total - 0.1) < 0.05
    assert assign_splits(groups, seed=seed) == assignment


def test_rare_and_missing_article_types_are_bucketed() -> None:
    series = pl.Series("article_type", ["a"] * 12 + ["b"] * 3 + [None])
    classes = stratification_classes(series, min_class_count=10).to_list()
    assert classes == ["a"] * 12 + [RARE_CLASS] * 3 + [MISSING_CLASS]


def _kept(rows: int) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": list(range(rows)),
            "article_type": [("Tshirts", "Shirts", "Jeans")[i % 3] for i in range(rows)],
            "dhash": [f"{i // 3:016x}" for i in range(rows)],
        }
    )


def test_products_sharing_a_hash_always_share_a_split() -> None:
    table = build_split_table(_kept(600), seed=5)
    assert table.height == 600
    assert table["product_id"].to_list() == list(range(600))
    per_group = table.group_by("group_id").agg(pl.col("split").n_unique().alias("n"))
    assert per_group["n"].max() == 1
    assert set(table["split"].unique()) == {"train", "validation", "test"}
    assert table["group_id"].to_list()[:6] == [0, 0, 0, 3, 3, 3]


def test_split_table_does_not_depend_on_row_order() -> None:
    kept = _kept(600)
    expected = build_split_table(kept, seed=5)
    for shuffle_seed in range(4):
        shuffled = kept.sample(fraction=1.0, shuffle=True, seed=shuffle_seed)
        assert build_split_table(shuffled, seed=5).equals(expected)
