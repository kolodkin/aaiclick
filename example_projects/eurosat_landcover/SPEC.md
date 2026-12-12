EuroSAT Land-Cover — Technical Notes
---

# Pipeline

```
load_dataset ─► select_train ─► select_infer ─► needed_tiles ─┬─► embed_part ─┬─► collect_vectors ─► train ─► predict ─► generate_report
                                                              ├─► embed_part ─┤
                                                              └─► …  × embed_chunks
```

| Stage             | Where it runs | What it does                                                                                     |
|-------------------|---------------|--------------------------------------------------------------------------------------------------|
| `load_dataset`    | ClickHouse    | Reads the three Parquet splits via `url()`, tags each row with its `split`, one `concat`         |
| `select_train`    | ClickHouse    | One hash-ordered view with `limit=(train_per_class, "label")` — exactly n tiles per class        |
| `select_infer`    | ClickHouse    | Hash-ordered sample of the tiles not in the training sample, or all of them for `all`            |
| `needed_tiles`    | ClickHouse    | Filenames to embed: training sample, test split, inference sample                                |
| `embed_part`      | Python (CPU)  | CLIP-embeds the needed tiles where `cityHash64(filename, 2) % embed_chunks` is its chunk         |
| `collect_vectors` | ClickHouse    | Concats the chunks into `vectors`                                                                |
| `train`           | Python (CPU)  | Fits logistic regression on the training vectors; writes `model.npz` to the job cache            |
| `predict`         | Python (CPU)  | Loads `model.npz`; one prediction row per tile and role (`test`, `infer`)                        |
| `generate_report` | ClickHouse    | Accuracy, per-class precision and recall, confused pairs and label errors via `group_by`, `join` |

# Why logistic regression in Python

Measured during design on one seeded sample: CLIP ViT-B/32 vectors, 3,000 test-split tiles,
100 labelled train-split tiles per class.

| Approach                                               | Accuracy | Where it would run                     |
|--------------------------------------------------------|----------|----------------------------------------|
| Logistic regression (scikit-learn) on CLIP vectors     | 90.4%    | Python, seconds                        |
| 5 nearest labelled tiles, majority vote                | 83.4%    | Per-tile top-k — not in the Object API |
| Class average: nearest of 10 mean vectors              | 77.8%    | ClickHouse, `Computed` expressions     |
| ClickHouse `stochasticLogisticRegression`, one-vs-rest | 76.9%    | Raw SQL, one argument per dimension    |
| CLIP zero-shot from text prompts, no labels            | 40.6%    | Python                                 |

The class average plateaus near 78% however many labels it gets; ClickHouse's own logistic
regression is binary-only SGD that takes each of the 512 dimensions as a separate scalar argument
and still stays near 77% (same on chdb 26.11 and a 26.10 server). Fitting 5,130 weights takes
seconds in Python, so the classifier lives there and everything around it stays in ClickHouse.

# Why ClickHouse tables, not Storage Objects

The job writes back to ClickHouse twice — vectors, then predictions. Objects opened with
`open_object_from_url` are read-only, so each write would become an export round trip; at
~20–180 MB there is nothing to gain from leaving the data in files.

# Why a fixed chunk count

Embedding is ~90% of the run time, so it is the step that fans out. The job function builds
`embed_chunks` `embed_part` tasks up front, and the chunk rule — a hash of the filename — keeps
them disjoint without a coordinator. A runtime expander would size the fan-out to the data, but
needs `map`'s group and finalize plumbing; `map` itself keeps the input schema, so it cannot add
the vector column.

Each chunk loads CLIP in its own process. On one machine the workers share its cores:
`eurosat_landcover.sh` sets `OMP_NUM_THREADS` to cores ÷ `WORKERS`, without which four tasks on
four cores ran over four times slower than one. Chunks add little speed on a single machine; they
pay off when the workers run on several. Across machines, `train` and `predict` must see one job cache: point every
worker's `AAICLICK_CACHE_DIR` at a shared folder.

# Why the model is a file in the job cache

`train` and `predict` are separate tasks so inference runs without refitting. The model is 10
classes × 512 weights plus intercepts, saved as raw arrays in `JobCache("model")` and loaded with
`allow_pickle=False`: every task of a deployment can write the cache, so nothing loaded from it
may run code. `train` asserts that the arrays alone reproduce scikit-learn's probabilities. The
folder goes with the job, and spans machines only where an operator mounts a cache volume; a
10-row ClickHouse Object would work everywhere, but would not show the cache between tasks.

# Reading the images

PNG bytes stay in ClickHouse until `embed` reads them as `base64Encode(image.bytes)`: `.data()`
returns `String` columns as text, so raw bytes would not decode. See "Binary-Safe Object Data" in
`docs/designs/future.md`.
