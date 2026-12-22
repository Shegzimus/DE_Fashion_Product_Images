# Architecture

## Stages

Each stage is a plain function in `src/fashion_dataset/pipeline.py` (and `export.py`, `validate.py`, `publish/`). The CLI and the Airflow DAG call the same functions, so there is one implementation.

| Stage | Reads | Writes | Skipped when |
| --- | --- | --- | --- |
| `verify-raw` | `data/raw/fashion-dataset/` | `interim/raw_manifest.json` | never (cheap; counts files and hashes the CSVs) |
| `parse` | CSVs, `styles/*.json` | `interim/parse/` | raw digest and parser version match `stamp.json` |
| `images` | `images/*.jpg` | `interim/images/batch-NNNNN.parquet`, `errors/` | batch key matches (see below) |
| `curate` | parse output, image batches | `interim/curated/` | key over parse stamp, batch keys and split settings matches |
| `export` | curated tables, image batches | `processed/<name>/v<version>/` | `manifest.json` has the same build key |
| `validate` | a built dataset | nothing | never |
| `publish` | a built dataset | GCS objects, BigQuery tables | never; uploads and loads replace |

## Idempotency keys

- **Raw digest:** file counts and sizes plus the sha256 of both CSVs. Changing the raw data invalidates everything downstream.
- **Image batch key:** sha256 over the raw digest, the image config (size, WebP quality, greyscale) and the batch's ids. It is stored in the Parquet file's metadata, and the file is written last through a temporary name, so a crash never leaves a batch that looks finished.
- **Curate key:** parse stamp, every batch key and the split seed and class thresholds.
- **Export build key:** the curate key plus format version, dataset version, shard size and image settings. The directory is assembled beside its final location and swapped in only when complete.

A rerun therefore recomputes only what changed: a new split seed re-curates and re-exports but keeps the 14 minutes of image work.

## Parsing

`parse/` validates every CSV and JSON row into a frozen pydantic model at the boundary and writes polars frames with explicit schemas. Rows that fail validation are recorded in `failures.parquet` with the error, never dropped silently (the real data has none). The CSV parser rejoins fields beyond the ninth column into `productDisplayName`, which repairs the 22 names the original comma handling truncated. JSON files are parsed in chunks across worker processes.

## Images

`images.py` opens each JPEG, applies EXIF orientation, converts to RGB, records size, byte count, sha256, brightness statistics and a 64-bit dHash, then pads to a square on white (aspect ratio preserved) and encodes WebP. Failures are captured per image, not per batch, into `errors/batch-NNNNN.parquet`. Batches of 1,000 run in a process pool, or as one Airflow mapped task each.

## Curation

`quality.py` joins the parsed tables and the image results (inputs are de-duplicated by id first, so a bad id cannot explode a join) and evaluates the rules in [data_quality.md](data_quality.md). `splits.py` assigns groups to splits; `labels.py` builds label maps and class weights from the training split; `stats.py` computes exact per-channel mean and standard deviation from per-batch pixel histograms in parallel.

## Typing

The package passes Pyright strict and mypy strict. Boundaries are typed: pydantic models for source rows, polars schemas for tables, `Protocol` adapters for the Kaggle and Google clients, `NewType`/`StrEnum` for ids and categories, and frozen slotted dataclasses for results.

## Airflow

The DAG (`airflow/dags/fashion_ml_dataset.py`) imports `fashion_dataset` inside tasks to keep parsing fast. XCom carries only counts and batch indexes; each stage reads its inputs from `data/`, so a task can be retried or the DAG re-triggered safely. `LocalExecutor` runs up to 6 batch tasks at once.
