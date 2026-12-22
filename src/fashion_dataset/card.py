from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import polars as pl

from fashion_dataset.types import Split

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fashion_dataset.pipeline import DatasetStats
    from fashion_dataset.quality import QualityReport

SOURCE_URL: Final = "https://www.kaggle.com/datasets/paramaggarwal/fashion-product-images-dataset"
HF_DTYPES: Final[dict[type[pl.DataType], str]] = {
    pl.Int64: "int64",
    pl.Float64: "float64",
    pl.String: "string",
    pl.Boolean: "bool",
}


def _is_image(dtype: pl.DataType) -> bool:
    return isinstance(dtype, pl.Struct) and {field.name for field in dtype.fields} == {
        "bytes",
        "path",
    }


def _dtype_name(dtype: pl.DataType) -> str:
    return HF_DTYPES.get(type(dtype), "string")


def hf_features(schema: Mapping[str, pl.DataType]) -> dict[str, dict[str, str]]:
    """The ``datasets`` feature description, so an image struct loads as an Image column."""
    return {
        name: {"_type": "Image"}
        if _is_image(dtype)
        else {"dtype": _dtype_name(dtype), "_type": "Value"}
        for name, dtype in schema.items()
    }


def render_quality_markdown(report: QualityReport) -> str:
    lines = [
        "# Data quality report",
        "",
        f"{report.products:,} products were parsed; {report.kept:,} are in the dataset.",
        "",
        "## Rules",
        "",
        "| Rule | Severity | Violations | Example ids |",
        "| --- | --- | ---: | --- |",
    ]
    lines.extend(
        f"| `{rule.name}` | {rule.severity} | {rule.violations:,} | "
        f"{', '.join(map(str, rule.example_ids)) or '-'} |"
        for rule in report.rules
    )
    lines += ["", "## Quarantined products", ""]
    lines += [
        f"- `{reason}`: {count:,}" for reason, count in sorted(report.quarantined.items())
    ] or ["- none"]
    lines += ["", "## Row flags", ""]
    lines += [f"- `{flag}`: {count:,}" for flag, count in sorted(report.flags.items())]
    lines += ["", "## CSV vs JSON disagreements", ""]
    lines += [
        f"- `{field}`: {count:,}" for field, count in sorted(report.csv_json_disagreements.items())
    ] or ["- none"]
    return "\n".join(lines) + "\n"


@dataclass(frozen=True, slots=True, kw_only=True)
class CardInputs:
    version: str
    image_size: int
    greyscale: bool
    stats: DatasetStats
    report: QualityReport
    schema: Mapping[str, pl.DataType]
    shard_counts: Mapping[str, int]


def render_dataset_card(inputs: CardInputs) -> str:
    version, image_size, greyscale = inputs.version, inputs.image_size, inputs.greyscale
    stats, report, schema, shard_counts = (
        inputs.stats,
        inputs.report,
        inputs.schema,
        inputs.shard_counts,
    )
    present = [split for split in Split if shard_counts.get(split.value, 0) > 0]
    front_matter = [
        "---",
        "license: other",
        "license_name: see-source",
        f"pretty_name: Fashion Product Images (ML-ready) v{version}",
        "task_categories:",
        "- image-classification",
        "- image-to-text",
        "language:",
        "- en",
        "configs:",
        "- config_name: default",
        "  data_files:",
    ]
    for split in present:
        front_matter += [f"  - split: {split.value}", f"    path: data/{split.value}-*.parquet"]
    front_matter += ["dataset_info:", "  features:"]
    for column, feature in hf_features(schema).items():
        front_matter.append(f"  - name: {column}")
        front_matter.append(
            f"    dtype: {'image' if feature['_type'] == 'Image' else feature['dtype']}"
        )
    front_matter.append("  splits:")
    for split in present:
        front_matter += [
            f"  - name: {split.value}",
            f"    num_examples: {stats.split_sizes[split.value]}",
        ]
    front_matter.append("---")

    sizes = " / ".join(f"{stats.split_sizes[split.value]:,}" for split in Split)
    mean = ", ".join(f"{value:.4f}" for value in stats.channel_stats.mean)
    std = ", ".join(f"{value:.4f}" for value in stats.channel_stats.std)
    quarantined = sum(report.quarantined.values())
    body = f"""
# Fashion Product Images (ML-ready) v{version}

A cleaned, deduplicated, split and indexed rebuild of the Myntra fashion product dataset
([source on Kaggle]({SOURCE_URL})). Every product has a standardized {image_size}x{image_size}
WebP image, text, price and 8 label targets with integer indices, and a leak-free split.

## Splits

train / validation / test = {sizes} products. Splits are stratified on article type and built over
groups of images with an identical perceptual hash, so near-duplicates never straddle splits.
{quarantined:,} of {report.products:,} products were quarantined (see `quality_report.md`) and are
only present in `metadata/quarantine.parquet`.

## Images

Aspect ratio is preserved: images are padded with white to a square of {image_size}px, EXIF
orientation is applied and the result is encoded as WebP. Original size, hash and quality flags
are columns. {"A greyscale variant is in `image_grey`." if greyscale else ""}

Normalization statistics from the training split (pixels in [0, 1]):
mean = ({mean}), std = ({std}).

## Labels

`label_maps.json` lists the classes per target, alphabetically, from the training split only.
`*_idx` is the index into that list, or `-1` for a missing, rare (fewer than the configured
training count) or unseen class: use `-1` as the loss `ignore_index`. Class weights are included.

## Files

- `data/{{split}}-NNNNN-of-NNNNN.parquet`: images, labels, text, numbers, flags
- `metadata/`: all products (including quarantined), attributes, image URLs, sizes, raw JSON
- `label_maps.json`, `stats.json`, `quality_report.md`, `manifest.json` (sha256 of every file)

## Loading

```python
from datasets import load_dataset

ds = load_dataset("parquet", data_files={{"train": "data/train-*.parquet"}})["train"]
ds = ds.cast_column("image", Image())  # local Parquet has no feature types, so cast the image
```

## Licence and source

The data comes from the Kaggle dataset linked above, which is derived from Myntra product pages.
The licence has not been verified here: check the source page before redistributing, and treat
this rebuild as for research and education.
"""
    return "\n".join(front_matter) + "\n" + body
