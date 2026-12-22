from pathlib import Path
from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from fashion_dataset.images import ImageConfig

KAGGLE_DATASET = "paramaggarwal/fashion-product-images-dataset"
DATASET_DIRNAME = "fashion-dataset"


class Settings(BaseSettings):
    """Runtime configuration; every field can be set with a ``FASHION_`` environment variable."""

    model_config = SettingsConfigDict(env_prefix="FASHION_", frozen=True, validate_default=True)

    data_dir: Path = Path("data")
    workers: Annotated[int, Field(ge=1)] = 6
    parse_chunk_size: Annotated[int, Field(ge=1)] = 2000
    image_size: Annotated[int, Field(ge=32, le=2048)] = 384
    webp_quality: Annotated[int, Field(ge=1, le=100)] = 90
    image_batch_size: Annotated[int, Field(ge=1)] = 1000
    greyscale: bool = False
    split_seed: int = 42
    min_class_count: Annotated[int, Field(ge=1)] = 10
    min_train_count: Annotated[int, Field(ge=1)] = 5
    gcp_project: str | None = None
    gcs_bucket: str | None = None
    bq_staging_dataset: str = "de_dataset_staging"
    bq_warehouse_dataset: str = "de_dataset_warehouse"
    bq_location: str | None = None

    @field_validator("data_dir")
    @classmethod
    def _make_absolute(cls, value: Path) -> Path:
        return value.expanduser().resolve()

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw" / DATASET_DIRNAME

    @property
    def styles_dir(self) -> Path:
        return self.raw_dir / "styles"

    @property
    def images_dir(self) -> Path:
        return self.raw_dir / "images"

    @property
    def styles_csv(self) -> Path:
        return self.raw_dir / "styles.csv"

    @property
    def images_csv(self) -> Path:
        return self.raw_dir / "images.csv"

    @property
    def interim_dir(self) -> Path:
        return self.data_dir / "interim"

    @property
    def parse_dir(self) -> Path:
        return self.interim_dir / "parse"

    @property
    def curated_dir(self) -> Path:
        return self.interim_dir / "curated"

    @property
    def image_batches_dir(self) -> Path:
        return self.interim_dir / "images"

    @property
    def image_config(self) -> ImageConfig:
        return ImageConfig(
            image_size=self.image_size, webp_quality=self.webp_quality, greyscale=self.greyscale
        )

    @property
    def raw_manifest_path(self) -> Path:
        return self.interim_dir / "raw_manifest.json"

    @property
    def processed_dir(self) -> Path:
        return self.data_dir / "processed"
