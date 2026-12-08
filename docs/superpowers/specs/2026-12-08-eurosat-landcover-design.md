EuroSAT Land-Cover Classification — Example Project Design
---

# Intent

A new local-mode example project, `example_projects/eurosat_landcover/`, that classifies
satellite image tiles by land cover. Its point is the platform tradeoff between compute and
implementation: ClickHouse does the data work (load, sample, store vectors, join, report), and
Python does the two steps SQL does badly — turning images into vectors and fitting a classifier.
`SPEC.md` in the project records the measured numbers behind that split.

# Goals, non-goals, anti-goals

- **Goals**: one command runs end to end on a laptop CPU in about 2 minutes at defaults; reports
  overall and per-class accuracy plus the classes most often confused; uses the aaiclick API only.
- **Non-goals**: training or fine-tuning an image model; GPU support; the 13-band multispectral
  variant; distributed mode; Storage Objects (`open_object_from_url`).
- **Anti-goals**: raw ClickHouse queries (`ch.query` / `ch.command`) — forbidden by
  `example_projects/CLAUDE.md`; a result that varies between runs with the same params.

# Data

EuroSAT RGB from Hugging Face (`blanchon/EuroSAT_RGB`): 64×64 Sentinel-2 tiles, 10 land-cover
classes, MIT license per the dataset card. Loaded with `create_object_from_url`, Parquet format,
`ch_settings={"max_http_get_redirects": 10}` (Hugging Face redirects twice to a CDN):

| Split | URL | Rows | Size |
|-------|-----|------|------|
| train | `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/train/0.parquet` | 16,200 | 105 MB |
| test  | `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/test/0.parquet`  | 5,400  | 35 MB  |

Columns: `image` struct `<bytes binary, path string>` (`bytes` is a complete PNG, ~5 KB; `path`
is null), `label` Int64 0–9, `filename` (e.g. `AnnualCrop_1002.tif` — a name only, the bytes are
PNG). Class names live in the Parquet `huggingface` metadata, not a column; the project keeps them
as a constant list in label order: Annual Crop, Forest, Herbaceous Vegetation, Highway, Industrial
Buildings, Pasture, Permanent Crop, Residential Buildings, River, SeaLake.

# Parameters

```bash
./eurosat_landcover.sh --params '{"tiles": 3000, "train_per_class": 100}'
```

| Param | Default | Range | Meaning |
|-------|---------|-------|---------|
| `tiles` | 3000 | 1–5,400 | Test tiles to classify |
| `train_per_class` | 100 | 1–1,195 | Labelled train tiles per class the classifier learns from |

Out-of-range values fail in the `@job` body with a clear `ValueError`, before any download.
The train split is not balanced (per class, label order: 1,791 / 1,787 / 1,799 / 1,505 / 1,492 /
1,195 / 1,481 / 1,863 / 1,460 / 1,827), so `train_per_class` is capped at the smallest class,
Pasture's 1,195 — every class then gets exactly n tiles. *Design call.*

# Approaches considered

All measured on the same CLIP ViT-B/32 vectors, 3000 test tiles, labelled tiles from the train split:

| Approach | Accuracy at 100/class | Where it runs | Verdict |
|----------|----------------------|---------------|---------|
| Class average: one mean vector per class, nearest by cosine | 77.8% (plateaus ~78% with more labels) | ClickHouse via `Computed` | Rejected: 12 points lower |
| 5 nearest labelled tiles, majority vote | 83.4% | Needs a per-tile top-k; a cross join copies every vector pair | Rejected: not expressible in the API at this size |
| ClickHouse `stochasticLogisticRegression`, 10 one-vs-rest models | 76.9% (chdb 26.11 and server 26.10 alike) | ClickHouse, raw SQL with 512 scalar args | Rejected: low and raw SQL |
| **Logistic regression (scikit-learn) on CLIP vectors** | **90.4%** (94.9% with the full, unbalanced train split) | Python, seconds | **Chosen** |
| CLIP zero-shot from text prompts, no labels | 40.6% | Python | Rejected; may appear in `SPEC.md` as context |

Also rejected: Storage Objects + Python. The pipeline writes results back twice (vectors,
predictions); blob Objects are read-only, so each write becomes an export round trip without
saving anything at ~20 MB. Storage Objects fit a large-scale or distributed variant better.

# Pipeline

Local mode (embedded chdb + SQLite). `@job("eurosat_landcover")` with these `@task`s:

1. **load_split(url)** ×2 — `create_object_from_url(url, columns=["image", "label", "filename"])`
   for train and test.
2. **sample_train(train, train_per_class)** — ten `view(where="label = c", order_by=..., limit=n)`
   views joined with `concat`, materialized with `name="train_sample", scope="job"`.
   Verified: views + `concat` yields exactly n rows per class.
3. **sample_tiles(test, tiles)** — a fixed-seed random sample of `tiles` rows
   (e.g. `order_by="cityHash64(filename)"`, `limit=tiles`), `name="tiles", scope="job"`.
4. **embed(obj)** ×2 — read `filename`, `label` and the PNG as base64
   (`with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})`), decode with
   Pillow, CLIP ViT-B/32 image vectors, L2-normalized, written back with
   `create_object_from_value` as an `Array(Float32)` column (the `movie_plot_rag` pattern).
   Batches of 128, `torch.set_num_threads` left at default.
5. **train(train_vectors)** — `LogisticRegression(max_iter=3000, C=10)` on the labelled vectors.
   The fitted model does not cross a task boundary as an Object: `train` and `predict` may be one
   task (builder's call) — what matters is that predictions are written back.
6. **predict** — predicted label per tile, written next to `filename` and the true `label`
   (`name="predictions", scope="job"`).
7. **report(predictions)** — all aggregation in ClickHouse (`group_by`, `agg`, `with_columns`,
   `join` with a small class-names Object), rendered by `report.py` with `Object.markdown()`.

Seed: fixed (0), so the same params give the same report.

# Report (markdown to stdout)

- **Run summary**: tiles classified, training tiles (counted from the sample, not computed), CLIP
  model, embedding time.
- **Overall accuracy**: one line, e.g. `- **Accuracy**: 90.4% (2,712 / 3,000)`.
- **By class** table: class, tiles, correct, accuracy, most often mistaken for.
- **Top confused pairs** table: true class → predicted class, count.
- **Sample misclassified tiles**: filename, true, predicted (first ~5).

# Constraints and known gaps

- **Binary columns through `.data()`**: chdb's client decodes `String` columns as UTF-8, so
  reading `image.bytes` directly raises `UnicodeDecodeError`. The base64 `Computed` column above
  works (verified on chdb). Worth a `docs/designs/future.md` entry — a binary-safe `.data()` path
  — but out of this project's scope.
- **Dependencies** (project `pyproject.toml`): copy `movie_plot_rag`'s source setup (`aaiclick`
  from `../../meta`, `aaiclick-client` from `../..` editable), `torch` from the `pytorch-cpu` index, `transformers`, `scikit-learn`,
  `pillow`. Newer `transformers` returns an output object from `get_image_features`; take
  `.pooler_output` when it is not a tensor.
- **First run** downloads ~600 MB of CLIP weights plus ~140 MB of Parquet.
- **Run time** at defaults: ~4,000 tiles × ~27 ms ≈ 2 minutes on a 4-core CPU.

# Project files and wiring

Follows `example_projects/CLAUDE.md` exactly:

- `eurosat_landcover/{__init__.py, __main__.py, constants.py, models.py, report.py}`,
  `pyproject.toml`, `uv.lock`, `eurosat_landcover.sh` (local-mode header), `.gitignore`.
- `README.md` — setext title, one paragraph, run command with the `--params` example.
- `SPEC.md` — the approaches table above and why each step runs where it runs. The numbers are
  copied from this design, labelled as measured during design on one seeded sample; they are
  not re-measured, and the shipped report prints its own accuracy, which may differ by a point
  or two. No accuracy threshold is enforced. *Design call.*
- `docs/user_guide/example_projects.md` — table row (Local) and a tab including the README.
- `.github/workflows/project-example.yaml` — add to the `options` list.
- `.github/workflows/run-all-projects.yaml` — add an `eurosat-landcover` job.

# Left to the builder

- Splitting or merging `train` / `predict`, and the exact Pydantic return models.
- The tile-sampling expression, as long as it is deterministic.
- Whether `load_split` materializes `image` as a tuple or as `image.bytes` (both load and both
  base64-encode; verified on chdb).
