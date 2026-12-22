import polars as pl
import pytest

from fashion_dataset.labels import IGNORE_INDEX, add_label_indices, build_label_maps


def _frame() -> pl.DataFrame:
    train = ["Shirts"] * 6 + ["Jeans"] * 3 + ["Hats"] * 5 + [None] * 2
    return pl.DataFrame(
        {
            "split": ["train"] * len(train) + ["validation"] * 3,
            "article_type": [*train, "Shirts", "Hats", "Socks"],
            "gender": ["Men"] * (len(train) + 3),
        }
    )


def test_only_frequent_training_classes_are_mapped_alphabetically() -> None:
    maps = build_label_maps(_frame(), targets=["article_type"], min_train_count=5)
    label_map = maps["article_type"]
    assert label_map.classes == ("Hats", "Shirts")
    assert label_map.train_counts == (5, 6)
    assert label_map.ignored_train_items == 5


def test_class_weights_are_balanced() -> None:
    label_map = build_label_maps(_frame(), targets=["article_type"], min_train_count=5)[
        "article_type"
    ]
    assert label_map.class_weights == pytest.approx((11 / (2 * 5), 11 / (2 * 6)))


def test_indices_use_the_ignore_value_for_rare_unseen_and_missing_labels() -> None:
    frame = _frame()
    maps = build_label_maps(frame, targets=["article_type"], min_train_count=5)
    indexed = add_label_indices(frame, maps)
    by_label = dict(
        zip(
            indexed["article_type"].to_list(),
            indexed["article_type_idx"].to_list(),
            strict=True,
        )
    )
    assert by_label["Hats"] == 0
    assert by_label["Shirts"] == 1
    assert by_label["Jeans"] == IGNORE_INDEX
    assert by_label["Socks"] == IGNORE_INDEX
    assert by_label[None] == IGNORE_INDEX


def test_validation_rows_never_influence_the_classes() -> None:
    frame = pl.DataFrame(
        {"split": ["train"] * 5 + ["validation"] * 50, "gender": ["Men"] * 5 + ["Women"] * 50}
    )
    maps = build_label_maps(frame, targets=["gender"], min_train_count=5)
    assert maps["gender"].classes == ("Men",)
