"""Loads the exported dataset with Hugging Face ``datasets``.

Usage: uv run --extra ml python examples/load_with_datasets.py [DATASET_DIR]
"""

import json
import sys
from pathlib import Path

from datasets import Image, load_dataset

DEFAULT_DIR = Path("data/processed/fashion-product-images-ml/v1.0.0")


def main() -> None:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_DIR
    dataset = load_dataset(
        "parquet",
        data_files={
            split: str(root / "data" / f"{split}-*.parquet")
            for split in ("train", "validation", "test")
        },
    )
    dataset = dataset.cast_column("image", Image())
    label_map = json.loads((root / "label_maps.json").read_text())["article_type"]
    sys.stdout.write(f"{dataset}\n")

    row = dataset["train"][0]
    index = row["article_type_idx"]
    name = label_map["classes"][index] if index >= 0 else "ignored"
    sys.stdout.write(f"{row['caption']!r} -> article_type {name} ({index})\n")
    sys.stdout.write(f"image: {row['image'].size}\n")


if __name__ == "__main__":
    main()
