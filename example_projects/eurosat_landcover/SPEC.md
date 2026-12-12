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
| `train`           | Python (CPU)  | Fits logistic regression on the training vectors; writes a 10-row `model` Object                 |
| `predict`         | Python (CPU)  | Reads `model`; one prediction row per tile and role (`test`, `infer`)                            |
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

The job writes back to ClickHouse at every step — samples, vectors, model, predictions. Objects opened with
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
pay off when the workers run on several.

# Why the CLIP weights are in the global cache

The ~600 MB of CLIP weights are the same for every chunk and every job, and they are files that
`from_pretrained` reads, not data to query. `embed_part` loads them from `GlobalCache("clip")`
(`cache_dir=cache.path`), so the first task on a machine downloads them and every later chunk and
job reads them from disk. A job-scoped cache would be removed after each job and download them
again on every run. Tasks that start cold at the same time rely on Hugging Face's own download lock.

# Why the model is a ClickHouse Object

`train` and `predict` are separate tasks so inference runs without refitting. The model is one
row per class — `label`, 512 `weights`, `bias` — in a job-scoped `model` Object, so `predict`
runs on any worker that reaches ClickHouse, with no shared folder between hosts, and the model
shows in lineage like every other result. `predict` sets those arrays on a fresh
`LogisticRegression` and calls its own `predict_proba`. A job-cache file would suit a large opaque model, such as a
fine-tuned network; this one fits a table.

# Reading the images

PNG bytes stay in ClickHouse until `embed_part` reads them as `base64Encode(image.bytes)`: `.data()`
returns `String` columns as text, so raw bytes would not decode. See "Binary-Safe Object Data" in
`docs/designs/future.md`.
