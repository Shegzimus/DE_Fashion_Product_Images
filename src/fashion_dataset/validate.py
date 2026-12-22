import io
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
from PIL import Image, UnidentifiedImageError

from fashion_dataset.export import MANIFEST_NAME, load_manifest, sha256_of
from fashion_dataset.labels import IGNORE_INDEX, LABEL_TARGETS
from fashion_dataset.types import Split

if TYPE_CHECKING:
    from pathlib import Path

    from fashion_dataset.export import Manifest


@dataclass(frozen=True, slots=True, kw_only=True)
class ValidationResult:
    problems: tuple[str, ...]
    files: int
    rows: int

    @property
    def ok(self) -> bool:
        return not self.problems


def validate_dataset(directory: Path, *, sample_images: int = 25) -> ValidationResult:
    """Re-reads a built dataset and checks it against its own manifest and invariants."""
    if not (directory / MANIFEST_NAME).exists():
        return ValidationResult(problems=(f"{MANIFEST_NAME} is missing",), files=0, rows=0)
    manifest = load_manifest(directory)
    problems = _check_files(directory, manifest)
    shards = sorted((directory / "data").glob("*.parquet"))
    rows = 0
    if shards:
        columns = ["product_id", "split", "group_id", *LABEL_TARGETS]
        columns += [f"{target}_idx" for target in LABEL_TARGETS]
        keys = pl.concat(
            [
                pl.read_parquet(path, columns=columns).with_columns(
                    shard=pl.lit(path.name.split("-", maxsplit=1)[0])
                )
                for path in shards
            ]
        )
        rows = keys.height
        problems += _check_rows(directory, manifest, keys)
        problems += _check_images(shards, manifest.image_size, sample_images)
    else:
        problems.append("no data shards found")
    return ValidationResult(problems=tuple(problems), files=len(manifest.files), rows=rows)


def _check_files(directory: Path, manifest: Manifest) -> list[str]:
    problems: list[str] = []
    for entry in manifest.files:
        path = directory / entry.path
        if not path.exists():
            problems.append(f"{entry.path} is missing")
        elif path.stat().st_size != entry.bytes or sha256_of(path) != entry.sha256:
            problems.append(f"{entry.path} does not match its checksum")
        elif entry.rows is not None and _row_count(path) != entry.rows:
            problems.append(f"{entry.path} has an unexpected row count")
    return problems


def _row_count(path: Path) -> int:
    return int(pl.scan_parquet(path).select(pl.len()).collect().item())


def _check_rows(directory: Path, manifest: Manifest, keys: pl.DataFrame) -> list[str]:
    problems: list[str] = []
    if keys["product_id"].n_unique() != keys.height:
        problems.append("product ids are not unique across shards")
    if keys.filter(pl.col("split") != pl.col("shard")).height:
        problems.append("rows sit in a shard of a different split")
    for split in Split:
        found = keys.filter(pl.col("split") == split.value).height
        if found != manifest.split_sizes.get(split.value, 0):
            problems.append(f"{split.value} has {found} rows, expected the manifest's count")
    leaking = (
        keys.group_by("group_id").agg(pl.col("split").n_unique().alias("n")).filter(pl.col("n") > 1)
    )
    if leaking.height:
        problems.append(f"{leaking.height} image groups span more than one split")
    quarantine = pl.read_parquet(
        directory / "metadata" / "quarantine.parquet", columns=["product_id"]
    )
    if keys.join(quarantine, on="product_id", how="semi").height:
        problems.append("quarantined products appear in the data shards")
    problems += _check_label_maps(directory, keys)
    return problems


def _check_label_maps(directory: Path, keys: pl.DataFrame) -> list[str]:
    problems: list[str] = []
    label_maps = json.loads((directory / "label_maps.json").read_text())
    for target in LABEL_TARGETS:
        classes: list[str] = label_maps[target]["classes"]
        lookup = pl.DataFrame({"idx": range(len(classes)), "name": classes})
        mapped = keys.filter(pl.col(f"{target}_idx") != IGNORE_INDEX).join(
            lookup, left_on=f"{target}_idx", right_on="idx", how="left"
        )
        if mapped.filter(pl.col("name").is_null() | (pl.col("name") != pl.col(target))).height:
            problems.append(f"{target} indices disagree with label_maps.json")
    return problems


def _check_images(shards: list[Path], image_size: int, sample_images: int) -> list[str]:
    step = max(len(shards) // max(sample_images, 1), 1)
    problems: list[str] = []
    for path in shards[::step][:sample_images]:
        sample = pl.read_parquet(path, columns=["image"]).head(1)
        for image in sample["image"]:
            try:
                with Image.open(io.BytesIO(image["bytes"])) as decoded:
                    decoded.load()
                    if decoded.size != (image_size, image_size):
                        problems.append(f"{path.name} holds an image of size {decoded.size}")
            except UnidentifiedImageError, OSError:
                problems.append(f"{path.name} holds an undecodable image")
    return problems
