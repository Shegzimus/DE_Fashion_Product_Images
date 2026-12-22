"""Streams the exported shards into a PyTorch ``DataLoader`` for article-type classification.

PyTorch is not a dependency of this project; install it separately, e.g. ``uv pip install torch``.
Usage: uv run --extra ml python examples/torch_dataloader.py [DATASET_DIR]
"""

import io
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import torch
from datasets import Image, load_dataset
from PIL import Image as PILImage
from torch.utils.data import DataLoader

DEFAULT_DIR = Path("data/processed/fashion-product-images-ml/v1.0.0")


def main() -> None:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_DIR
    stats = json.loads((root / "stats.json").read_text())["channel_stats"]
    label_map = json.loads((root / "label_maps.json").read_text())["article_type"]
    mean = torch.tensor(stats["mean"]).view(3, 1, 1)
    std = torch.tensor(stats["std"]).view(3, 1, 1)

    def collate(rows: list[dict[str, Any]]) -> tuple[torch.Tensor, torch.Tensor]:
        images = []
        for row in rows:
            payload = row["image"]["bytes"]
            pixels = np.asarray(PILImage.open(io.BytesIO(payload)).convert("RGB"), dtype=np.float32)
            images.append((torch.from_numpy(pixels / 255.0).permute(2, 0, 1) - mean) / std)
        labels = torch.tensor([row["article_type_idx"] for row in rows])
        return torch.stack(images), labels

    train = load_dataset(
        "parquet", data_files=str(root / "data" / "train-*.parquet"), split="train"
    ).cast_column("image", Image(decode=False))
    loader = DataLoader(train, batch_size=32, shuffle=True, collate_fn=collate, num_workers=2)
    weights = torch.tensor(label_map["class_weights"])
    images, labels = next(iter(loader))
    sys.stdout.write(
        f"batch {tuple(images.shape)}, labels {labels[:8].tolist()}, "
        f"{len(weights)} classes (use -1 as ignore_index)\n"
    )


if __name__ == "__main__":
    main()
