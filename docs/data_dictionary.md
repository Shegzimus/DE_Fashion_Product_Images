# Data dictionary

## Shard columns (`data/*.parquet`)

| Column | Type | Description |
| --- | --- | --- |
| `product_id` | int | source product id, unique across shards |
| `split` | string | `train`, `validation` or `test`; also the shard file prefix |
| `image` | struct `{bytes, path}` | 384x384 WebP (white padding); `path` is `<id>.webp`. Hugging Face Image layout |
| `image_grey` | struct | only when built with `FASHION_GREYSCALE=true` |
| `gender`, `master_category`, `sub_category`, `article_type`, `base_colour`, `season`, `usage`, `age_group` | string | label text, null when unknown |
| `<label>_idx` | int | index into `label_maps.json`; `-1` for missing, rare or unseen classes |
| `name` | string | product display name (CSV-repaired where needed) |
| `caption` | string | `name: gender base_colour article_type`, a ready-made image-text pair |
| `description`, `style_note`, `materials_care_desc`, `size_fit_desc` | string | plain text with HTML removed; null when absent |
| `price`, `discounted_price` | float | currency units of the source |
| `discount_pct` | float | `(price - discounted_price) / price * 100` |
| `year` | int | catalogue year, 2007 to 2019 |
| `rating` | int | `myntra_rating`; 0 for most products |
| `brand_name` | string | |
| `width`, `height` | int | original image size in pixels |
| `dhash` | string | 16-hex difference hash of the original |
| `group_id` | int | products with the same hash share a group, and a split |
| `csv_repaired`, `csv_json_disagree`, `missing_labels`, `zero_price`, `low_resolution`, `upscaled`, `near_blank` | bool | quality flags, see [data_quality.md](data_quality.md) |

## Metadata tables (`metadata/*.parquet`)

| File | Rows | Columns |
| --- | --- | --- |
| `products` | all 44,446 | every parsed field: identifiers, labels, prices, dates (`catalog_added_at`), `display_categories` list, text, the ten most common attributes as `attr_*` columns, image statistics (`source_sha256`, `dhash`, brightness), flags, `identical_image_group`, `duplicate_of`, `quarantine_reason`, `split`, `group_id`, `*_idx` |
| `quarantine` | 791 | `product_id`, `reason`, `detail` |
| `attributes` | long format | `product_id`, `name`, `value` for every attribute key (198 distinct) |
| `image_urls` | long format | `product_id`, `angle`, `url` (up to 8 angles) |
| `sizes` | long format | `product_id`, `sku_id`, `name`, `value`, `available`, `inventory_count`, `available_count` |
| `raw_json` | 44,446 | `product_id`, `raw_json`: the untouched source document |

## Other files

- `label_maps.json`: per target, `classes` (alphabetical, from train), `train_counts`, `class_weights`, `ignored_train_items`.
- `stats.json`: split sizes, class counts per split, and per-channel `mean`/`std` of the training images.
- `manifest.json`: name, version, settings, split sizes, and the size, sha256 and row count of every file.
