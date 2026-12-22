# Data quality

Everything here comes from running the pipeline on the full dataset; `quality_report.json` in each built dataset has the same numbers.

## Rules

Rules marked *error* stop `curate`; *warn* rules are reported only.

| Rule | Severity | Violations |
| --- | --- | ---: |
| `unique_id` | error | 0 |
| `price_not_negative` | error | 0 |
| `discount_not_above_price` | error | 0 |
| `price_positive` | warn | 4 |
| `year_in_range` (1990-2030) | warn | 0 |
| `known_gender`, `known_master_category`, `known_season` | warn | 0 |
| `known_usage` | warn | 1 (`Home`) |

CSV and JSON agree on every label, year and name they share (0 disagreements). Every id appears in both sources. The JSON is treated as authoritative and the CSV fills gaps.

## Quarantine

A quarantined product keeps its metadata row (with `quarantine_reason`) in `metadata/products.parquet` and `metadata/quarantine.parquet`, but has no image row in a shard and no split.

| Reason | Products | Rule |
| --- | ---: | --- |
| `no_image` | 5 | no JPEG on disk (ids 12347, 39401, 39403, 39410, 39425; 5 `images.csv` links are the literal `undefined`) |
| `unreadable_image` | 0 | the file could not be decoded |
| `conflicting_duplicate` | 14 | byte-identical image shared by products with different article types: every member is removed |
| `duplicate_image` | 772 | byte-identical image with the same article type: the lowest id is kept |

Precedence: unreadable, no image, conflicting duplicate, duplicate.

## Flags (kept, not removed)

| Flag | Products (of 44,446) | Meaning |
| --- | ---: | --- |
| `csv_repaired` | 22 | the CSV name was rejoined after an unquoted comma; matches the JSON |
| `missing_labels` | 345 | at least one label is null (indexed as `-1`) |
| `zero_price` | 4 | price is 0, including a load-test row |
| `low_resolution` / `upscaled` | 119 | short side under 224 px, so it was enlarged to reach the target size |
| `near_blank` | 2 | almost no variation in the image |
| `csv_json_disagree` | 0 | CSV and JSON labels differ |

## Other findings

- 119 of the 143 original article types remain indexed; the rest fall under the minimum training count and map to `-1`.
- `usage` is unusable for 263 training items (missing or too rare); the CSV has 316 `NA` and 1 empty value.
- `Home` appears once and `Sporting Goods` 25 times in `master_category`.
- Perceptual duplicates: 1,132 groups of equal dHash cover 3,340 kept products (largest group 108), which is why splits are grouped.
- Prices run from 0 to 28,950 with a median of 1,199.
