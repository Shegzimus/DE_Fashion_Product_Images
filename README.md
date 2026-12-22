# Fashion Product Images: an ML-ready dataset pipeline

Turns the [Fashion Product Images](https://www.kaggle.com/datasets/paramaggarwal/fashion-product-images-dataset) data (44,446 Myntra products, 14 GB of photos plus per-product JSON) into a **versioned, validated dataset you can train on**: standardized images, clean labels and text, duplicate-safe train/validation/test splits, label maps, normalization statistics and a dataset card.

It is a typed Python 3.14 package with a CLI (`fashion-ds`), an Airflow 3 DAG for orchestration, and an optional publish step to Google Cloud. Every stage is idempotent and resumable, and the whole test suite runs offline.

| | |
| --- | --- |
| **Input** | `styles.csv`, `images.csv`, 44,446 `styles/*.json`, 44,441 `images/*.jpg` already on disk (no download needed) |
| **Output** | `data/processed/fashion-product-images-ml/v1.0.0/`: 43,655 products as zstd Parquet shards (465 MB), 8 label targets, text, prices, flags, metadata tables, manifest with sha256 |
| **Splits** | 34,918 train / 4,368 validation / 4,369 test, stratified on article type, grouped by image hash so near-duplicates never leak across splits |
| **Full run** | parse 7 s, images 14 min 38 s (6 workers), curate 26 s, export 4 s |
| **Checks** | ruff, Pyright strict (the engine behind Pylance), mypy strict, 135 tests at 98% coverage, CI on every PR |

## What changed from the original project

The first version (2024) was an Airflow 2 + Celery ETL that never loaded data into BigQuery, read only `styles.csv` (10 of its columns) and produced greyscale JPEGs. The 832 MB of per-product JSON, with prices, brands, descriptions, 198 attribute keys, sizes and image URLs, went unused. This rebuild:

- uses **every source**: CSV, image CSV, all JSON (flattened core fields, HTML-stripped descriptions, top attributes pivoted wide, the rest kept long, sizes, 8 image URLs per product, raw JSON)
- repairs the **22 product names** the CSV truncates at an unquoted comma (they match the JSON on all 22)
- finds and quarantines **unusable products** instead of passing them on (see [data quality](docs/data_quality.md))
- builds **leak-free splits** and the label maps and statistics a training loop needs
- is **typed, tested and idempotent**, with secrets, Terraform state and a case-sensitive Dockerfile name fixed

## Quickstart

Requires [uv](https://docs.astral.sh/uv/) and the raw dataset in `data/raw/fashion-dataset/` (`styles.csv`, `images.csv`, `styles/`, `images/`).

```bash
uv sync
uv run fashion-ds build        # parse -> images -> curate -> export
uv run fashion-ds validate     # checksums, leakage, label maps, sample images
```

The raw data is never downloaded unless you ask: add `--allow-download` (and `uv sync --extra kaggle`, with Kaggle credentials) to fetch it when it is missing. Stages can also be run one at a time:

| Command | Does | Output |
| --- | --- | --- |
| `fashion-ds verify-raw` | check and fingerprint the raw data | `data/interim/raw_manifest.json` |
| `fashion-ds parse` | parse CSV, image CSV and all JSON | `data/interim/parse/` |
| `fashion-ds images [--limit N]` | pad-resize to 384x384 WebP in resumable batches | `data/interim/images/` |
| `fashion-ds curate` | quality rules, quarantine, splits, labels, statistics | `data/interim/curated/` |
| `fashion-ds export` | write the versioned dataset directory | `data/processed/...` |
| `fashion-ds validate [PATH]` | re-read and verify a built dataset | |
| `fashion-ds publish [--bigquery]` | optional upload to GCS / BigQuery | |

Every stage skips itself when its inputs have not changed; `--force` rebuilds.

## Architecture

```mermaid
flowchart LR
    raw[(data/raw<br/>CSV, JSON, JPEG)] --> verify[verify-raw<br/>fingerprint]
    verify --> parse[parse<br/>pydantic rows to Parquet]
    verify --> images[images<br/>pad-resize, WebP, dHash<br/>1,000 per batch]
    parse --> curate
    images --> curate[curate<br/>rules, quarantine,<br/>splits, labels, stats]
    curate --> export[export<br/>shards, metadata,<br/>manifest, card]
    export --> validate[validate]
    validate -. optional .-> gcs[(GCS)]
    gcs -.-> bq[(BigQuery)]
```

See [docs/architecture.md](docs/architecture.md) for the stage contracts and the idempotency keys.

## The dataset

```
fashion-product-images-ml/v1.0.0/
  data/{train,validation,test}-NNNNN-of-NNNNN.parquet   images + labels + text + numbers + flags
  metadata/                                             products, quarantine, attributes, image_urls, sizes, raw_json
  label_maps.json  stats.json  quality_report.{json,md}  manifest.json  README.md (dataset card)
```

Each shard row holds the image (`{bytes, path}`, the Hugging Face layout), the 8 label columns and their `*_idx`, `name`, a generated `caption`, description and style text, price, discounted price, discount %, year, rating, original size, `dhash`, `group_id` and quality flags. The full column list is in [docs/data_dictionary.md](docs/data_dictionary.md).

**Images** keep their aspect ratio: EXIF orientation is applied, the image is padded with white to a square and re-encoded as WebP at 384 px (configurable; an optional greyscale column is available). Train-split statistics for normalization (pixels in [0, 1]): mean (0.891, 0.878, 0.874), std (0.245, 0.258, 0.262).

**Labels** (`gender`, `master_category`, `sub_category`, `article_type`, `base_colour`, `season`, `usage`, `age_group`) are mapped to indices alphabetically from the **training split only**. Missing, rare (fewer than 5 training examples) and unseen classes get `-1`, which you pass as the loss `ignore_index`. `label_maps.json` also carries class counts and class weights. `article_type` has 119 indexed classes; 53 training items fall in the ignored rare tail.

### Loading it

```python
import polars as pl

train = pl.read_parquet("data/processed/fashion-product-images-ml/v1.0.0/data/train-*.parquet")
```

```python
from datasets import Image, load_dataset   # uv sync --extra ml

ds = load_dataset("parquet", data_files={"train": "data/train-*.parquet"})["train"]
ds = ds.cast_column("image", Image())      # local Parquet carries no feature types
```

[examples/load_with_datasets.py](examples/load_with_datasets.py) runs against a built dataset, and [examples/torch_dataloader.py](examples/torch_dataloader.py) shows a PyTorch `DataLoader` with the normalization statistics and `-1` ignore index. PyTorch is not a dependency of this project.

## Data quality at a glance

44,446 products parsed, 43,655 kept, 791 quarantined (kept in `metadata/quarantine.parquet` with a reason):

| Reason | Products |
| --- | ---: |
| `duplicate_image` (byte-identical image, lowest id kept) | 772 |
| `conflicting_duplicate` (identical image, different article type: all members dropped) | 14 |
| `no_image` (no JPEG on disk) | 5 |

Seven identical-image pairs carry *different* article types. Keeping either would teach a model a coin flip, so both members of each pair are removed. Rows are also flagged rather than dropped when they are CSV-repaired (22), missing a label (345), zero-priced (4, including a `RTV_LoadTest` row), low-resolution/upscaled (119) or near-blank (2). Details and the rule list: [docs/data_quality.md](docs/data_quality.md).

## Split methodology

Splits are assigned over **groups**, not rows: products whose images share a 64-bit difference hash are one group (1,132 multi-item groups cover 3,340 products, the largest has 108), so a model never sees a near-copy of a test image in training. A seeded, deterministic greedy assigner places each group in the split furthest below its 80/10/10 target for that group's classes. Article types with fewer than 10 items are pooled for stratification only. The splitter is my own small, fully typed implementation, so it has no scikit-learn dependency and is covered by property tests (deterministic, no group in two splits, ratios within tolerance).

## Airflow

```bash
cp airflow/.env.example airflow/.env      # fill in the generated secrets
docker compose -f airflow/docker-compose.yml up --build
```

Airflow 3.4 on Python 3.14 with `LocalExecutor` and Postgres; the UI is at <http://localhost:8081>. The `fashion_ml_dataset` DAG is manual and runs `verify_raw -> parse -> plan_image_batches -> process_image_batch (one mapped task per batch, 6 at a time) -> curate -> export -> validate -> publish`. Params: `allow_download`, `force`, `limit`, `publish`, `bigquery`, all off by default. On the full dataset the DAG finishes in about a minute when batches already exist, because every stage reuses what is up to date. The Docker build is checked in CI; see the PR notes for what has been run locally.

## Optional: publish to Google Cloud

Nothing touches the cloud unless you configure and ask for it.

```bash
cd terraform && cp terraform.tfvars.example terraform.tfvars   # set your project
terraform init && terraform plan                               # bucket + two BigQuery datasets
export FASHION_GCS_BUCKET=<bucket> FASHION_GCP_PROJECT=<project>
uv sync --extra gcp && uv run fashion-ds publish --bigquery
```

`publish` validates the dataset first, uploads it under `fashion-product-images-ml/v1.0.0/` (manifest last), and loads the metadata tables into BigQuery with replace semantics, using Application Default Credentials.

## Configuration

All settings are environment variables with a `FASHION_` prefix (or `--data-dir` on the CLI).

| Variable | Default | Meaning |
| --- | --- | --- |
| `FASHION_DATA_DIR` | `./data` | root of `raw/`, `interim/`, `processed/` |
| `FASHION_WORKERS` | 6 | processes for parsing and image batches |
| `FASHION_IMAGE_SIZE` | 384 | square output size in pixels |
| `FASHION_WEBP_QUALITY` | 90 | WebP quality |
| `FASHION_IMAGE_BATCH_SIZE` | 1000 | images per resumable batch |
| `FASHION_GREYSCALE` | false | also store a greyscale image column |
| `FASHION_SPLIT_SEED` | 42 | seed for split assignment |
| `FASHION_MIN_CLASS_COUNT` | 10 | classes below this are pooled when stratifying |
| `FASHION_MIN_TRAIN_COUNT` | 5 | classes below this in train get index `-1` |
| `FASHION_GCS_BUCKET`, `FASHION_GCP_PROJECT` | unset | enable `publish` |
| `FASHION_BQ_STAGING_DATASET`, `FASHION_BQ_WAREHOUSE_DATASET` | `de_dataset_staging`, `de_dataset_warehouse` | BigQuery targets |

## Development

```bash
make sync            # uv sync --all-extras
make check           # ruff format/check, pyright strict, mypy strict, pytest with coverage
make airflow-env && make typecheck-airflow && make test-airflow   # the Airflow 3 side
pre-commit install   # ruff, pyright, secret and large-file checks
```

- **Types:** Pyright strict (the same engine as Pylance, configured in `pyproject.toml`, so the editor and CI agree) plus mypy strict with the pydantic plugin. There is no `Any` in `src/` and no bare `type: ignore`. Untyped SDKs (Kaggle, Google Cloud) sit behind small `Protocol` adapters in `src/fashion_dataset/adapters/`. Row validation uses pydantic v2; tables are polars.
- **Style:** ruff with `select = ["ALL"]` and a short, justified ignore list; comments only where the "why" is not obvious.
- **Tests:** pytest with Hypothesis property tests, fully offline (a socket guard fails any network use). The suite builds a synthetic 40-product dataset that reproduces the real quirks: comma-broken names, `undefined` links, a corrupt image, byte-identical and near-white images, tiny and huge images, rare classes. No licensed images are in the repo. Coverage must stay above 90%.
- **CI:** lint and type checks, tests, an Airflow job (pyright strict and DAG tests including `dag.test()` end to end), a Docker build, and `terraform fmt`/`validate`.

## Project layout

```
src/fashion_dataset/   config, ingest, parse/, images, quality, splits, labels, stats, pipeline,
                       export, validate, card, publish/, adapters/, cli
airflow/               Dockerfile, docker-compose.yml, dags/fashion_ml_dataset.py
terraform/             bucket + BigQuery datasets (optional)
tests/  examples/  docs/
```

## Limitations and licence

- The dataset's licence is not stated clearly at the source, so this repository does not redistribute the data. Check the [Kaggle page](https://www.kaggle.com/datasets/paramaggarwal/fashion-product-images-dataset) before sharing a built dataset; the generated card says the same. The code is Apache-2.0.
- Perceptual-hash grouping catches identical and near-identical images, not the same garment photographed twice.
- `myntra_rating` is 0 for 54% of kept products and several attributes are sparse; see the data dictionary.
- Labels are the source's own. Seven label conflicts were found and dropped; others may remain.
- Training is out of scope: the pipeline stops at a dataset ready for a model.
