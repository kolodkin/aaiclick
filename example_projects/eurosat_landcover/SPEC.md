EuroSAT Land-Cover — Technical Notes
---

# Pipeline

```
load_dataset ─┬─► select_train ─┬─► embed ─► train_and_predict ─► generate_report
              └─► select_infer ─┘
```

| Stage               | Where it runs | What it does                                                                                     |
|---------------------|---------------|--------------------------------------------------------------------------------------------------|
| `load_dataset`      | ClickHouse    | Reads the three Parquet splits via `url()`, tags each row with its `split`, one `concat`         |
| `select_train`      | ClickHouse    | Ten per-label views (`limit=train_per_class`) joined by `concat` — exactly n tiles per class     |
| `select_infer`      | ClickHouse    | Hash-ordered sample of the whole dataset, or every tile for `"all"`                              |
| `embed`             | Python (CPU)  | Dedupes the needed tiles by filename in SQL, then CLIP-embeds each tile once                     |
| `train_and_predict` | Python (CPU)  | Fits logistic regression; writes one prediction row per tile and role (`test`, `infer`)          |
| `generate_report`   | ClickHouse    | Accuracy, per-class precision and recall, confused pairs and label errors via `group_by`, `join` |

# Why logistic regression in Python

Measured during design on one seeded sample: CLIP ViT-B/32 vectors, 3,000 test-split tiles,
100 labelled train-split tiles per class.

| Approach                                                     | Accuracy | Where it would run                     |
|--------------------------------------------------------------|----------|----------------------------------------|
| Logistic regression (scikit-learn) on CLIP vectors           | 90.4%    | Python, seconds                        |
| 5 nearest labelled tiles, majority vote                      | 83.4%    | Per-tile top-k — not in the Object API |
| Class average: nearest of 10 mean vectors                    | 77.8%    | ClickHouse, `Computed` expressions     |
| ClickHouse `stochasticLogisticRegression`, one-vs-rest       | 76.9%    | Raw SQL, one argument per dimension    |
| CLIP zero-shot from text prompts, no labels                  | 40.6%    | Python                                 |

The class average plateaus near 78% however many labels it gets; ClickHouse's own logistic
regression is binary-only SGD that takes each of the 512 dimensions as a separate scalar argument
and still stays near 77% (same on chdb 26.11 and a 26.10 server). Fitting 5,130 weights takes
seconds in Python, so the classifier lives there and everything around it stays in ClickHouse.

# Why ClickHouse tables, not Storage Objects

The job writes back twice — vectors, then predictions. Objects opened with
`open_object_from_url` are read-only, so each write would become an export round trip; at
~20–180 MB there is nothing to gain from leaving the data in files.

# Why one embed task

Embedding is ~90% of the run time, but local mode runs tasks one at a time and CLIP already uses
every CPU core, so chunking it into `map` or dynamic tasks would add code without speed. `map`
also keeps the input schema, so it cannot add the vector column. Chunks pay off only in a
distributed variant with several workers.

# Reading the images

The PNG bytes stay inside the Parquet `image` struct and in ClickHouse until `embed`. They come
out as `base64Encode(image.bytes)` in a `Computed` column: the Object API returns `String`
columns as text, so raw binary would fail to decode.
