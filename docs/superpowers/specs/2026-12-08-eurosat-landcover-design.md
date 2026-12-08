EuroSAT Land-Cover Classification — Example Project Design
---

# Intent

A new local-mode example project, `example_projects/eurosat_landcover/`, that classifies
satellite image tiles by land cover. Its point is the platform tradeoff between compute and
implementation: ClickHouse does the data work (load, sample, store vectors, join, report), and
Python does the two steps SQL does badly — turning images into vectors and fitting a classifier.
`SPEC.md` in the project records the measured numbers behind that split.

# Goals, non-goals, anti-goals

- **Goals**: one command runs end to end on a laptop CPU (about 5 minutes at defaults, about
  14 with `"infer_tiles": "all"`); trains on n tiles per class, reports accuracy on the official
  test split, then infers labels for a sample of the whole dataset — or all of it — and reports how
  the predictions compare with the dataset's labels; uses the aaiclick API only.
- **Non-goals**: training or fine-tuning an image model; GPU support; the 13-band multispectral
  variant; distributed mode; Storage Objects (`open_object_from_url`).
- **No parallel embedding**: one `embed` task, no `map` / dynamic-task chunks. Local mode runs
  tasks one at a time and CLIP already uses every CPU core, so chunks add code without speed;
  `map` also cannot add a column (output schema equals input schema). Chunking belongs to a
  distributed variant.
- **Anti-goals**: raw ClickHouse queries (`ch.query` / `ch.command`) — forbidden by
  `example_projects/CLAUDE.md`; a result that varies between runs with the same params.

# Data

EuroSAT RGB from Hugging Face (`blanchon/EuroSAT_RGB`): 64×64 Sentinel-2 tiles, 10 land-cover
classes, MIT license per the dataset card. Loaded with `create_object_from_url`, Parquet format,
`ch_settings={"max_http_get_redirects": 10}` (Hugging Face redirects twice to a CDN):

| Split | URL | Rows | Size |
|-------|-----|------|------|
| train | `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/train/0.parquet` | 16,200 | 105 MB |
| validation | `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/validation/0.parquet` | 5,400 | 35 MB |
| test  | `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/test/0.parquet`  | 5,400  | 35 MB  |

The three splits together are the whole dataset: 27,000 tiles.

Columns: `image` struct `<bytes binary, path string>` (`bytes` is a complete PNG, ~5 KB; `path`
is null), `label` Int64 0–9, `filename` (e.g. `AnnualCrop_1002.tif` — a name only, the bytes are
PNG). Class names live in the Parquet `huggingface` metadata, not a column; the project keeps them
as a constant list in label order: Annual Crop, Forest, Herbaceous Vegetation, Highway, Industrial
Buildings, Pasture, Permanent Crop, Residential Buildings, River, SeaLake.

# Parameters

```bash
./eurosat_landcover.sh                                                  # defaults
./eurosat_landcover.sh --params '{"train_per_class": 400, "infer_tiles": "all"}'
```

| Param | Default | Range | Meaning |
|-------|---------|-------|---------|
| `train_per_class` | 100 | 1–1,195 | Training tiles per class, drawn from the train split |
| `infer_tiles` | 5000 | 1–27,000 or `"all"` | Tiles to infer labels for, drawn from the whole dataset |

The test set is not a parameter: always the official test split, all 5,400 tiles, so accuracy
is comparable between runs.

Out-of-range values fail in the `@job` body with a clear `ValueError`, before any download.
The train split is not balanced (per class, label order: 1,791 / 1,787 / 1,799 / 1,505 / 1,492 /
1,195 / 1,481 / 1,863 / 1,460 / 1,827), so `train_per_class` is capped at the smallest class,
Pasture's 1,195 — every class then gets exactly n tiles.

# Approaches considered

All measured on the same CLIP ViT-B/32 vectors, 3000 tiles from the test split, labelled tiles from the train split:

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

1. **load_dataset** — `create_object_from_url(url, columns=["image", "label", "filename"])` per
   split, tagged with a `split` column and joined with `concat` into one `dataset` Object
   (27,000 rows, `scope="job"`).
2. **select_train(dataset, train_per_class)** — ten
   `view(where="split = 'train' AND label = c", order_by=..., limit=n)` views joined with
   `concat`. Verified: views + `concat` yields exactly n rows per class.
3. **select_infer(dataset, infer_tiles)** — a fixed-seed random sample of the whole dataset
   (e.g. `order_by="cityHash64(filename)"`, `limit=infer_tiles`), or every row for `"all"`.
4. **embed** — every tile needed by training, the test split or inference, embedded **once**
   (the union, keyed by `filename`; filenames are unique across splits — the builder confirms).
   Read the PNG as base64 (`with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})`),
   decode with Pillow, CLIP ViT-B/32 image vectors, L2-normalized, written back with
   `create_object_from_value` as an `Array(Float32)` column (the `movie_plot_rag` pattern).
   Batches of 128.
5. **train_and_predict** — `LogisticRegression(max_iter=3000, C=10)` fitted on the training
   vectors, then applied to the test split and the inference set. Written back to ClickHouse:
   `filename`, `split`, true `label`, `predicted`, `confidence` (top class probability), and
   which role(s) the tile had (`test`, `infer`). The fitted model never leaves this task.
6. **report** — all aggregation in ClickHouse (`group_by`, `agg`, `with_columns`, `join` with
   a small class-names Object), rendered by `report.py` with `Object.markdown()`.

Seed: fixed (0), so the same params give the same report.

# Report (markdown to stdout)

Shape measured in a spike with `train_per_class=400`, `infer_tiles="all"`: test accuracy 93.4%;
inference agreement 93.4% over 27,000 tiles; 1,792 disagreements, 10 of them above 0.95 confidence.

- **Run summary**: training tiles (counted, n per class), test tiles, inferred tiles, CLIP model,
  embedding time.
- **Test accuracy**: one line (`- **Accuracy**: 93.4% (5,044 / 5,400)`), then a by-class table:
  class, tiles, accuracy, most often mistaken for (with count).
- **Inference**: agreement with the dataset's labels, disagreement count, and confident
  disagreements (confidence > 0.95) as possible label errors; a table of labelled vs predicted
  counts per class with the difference; the top 5 confused pairs (labelled as → predicted as, tiles);
  the confident disagreements listed by filename (at most 10).

# Constraints and known gaps

- **Binary columns through `.data()`**: chdb's client decodes `String` columns as UTF-8, so
  reading `image.bytes` directly raises `UnicodeDecodeError`. The base64 `Computed` column above
  works (verified on chdb). Worth a `docs/designs/future.md` entry — a binary-safe `.data()` path
  — but out of this project's scope.
- **Dependencies** (project `pyproject.toml`): copy `movie_plot_rag`'s source setup (`aaiclick`
  from `../../meta`, `aaiclick-client` from `../..` editable), `torch` from the `pytorch-cpu` index, `transformers`, `scikit-learn`,
  `pillow`. Newer `transformers` returns an output object from `get_image_features`; take
  `.pooler_output` when it is not a tensor.
- **First run** downloads ~600 MB of CLIP weights plus ~175 MB of Parquet.
- **Run time** is driven by embedding at ~30 ms per tile on a 4-core CPU: at defaults about
  10,000 unique tiles (1,000 train + 5,400 test + 5,000 inferred, minus overlap) ≈ 5 minutes;
  with `"infer_tiles": "all"`, 27,000 tiles ≈ 14 minutes.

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
- The inference-sampling expression, as long as it is deterministic.
- Whether `load_split` materializes `image` as a tuple or as `image.bytes` (both load and both
  base64-encode; verified on chdb).
