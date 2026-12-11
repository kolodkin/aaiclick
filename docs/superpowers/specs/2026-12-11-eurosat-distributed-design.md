EuroSAT Land-Cover — Distributed Variant
---

# Intent

Convert `example_projects/eurosat_landcover` from local to distributed mode so it shows what
scale-out looks like for an ML job: the slow step fans out across workers, and the trained model
is a table any worker can read. On one 4-core machine the run is no faster; the job graph and the
separate train / predict steps are the point.

# Goals

- Training and inference are separate tasks joined by a stored model.
- `embed` (~90% of run time) runs as parallel tasks, one per chunk.
- Inference never scores a tile the model was fitted on.

# Non-goals

- Task cache directories (`docs/designs/future.md` "Task Cache Directories"). Each `embed_part`
  loads CLIP itself; this project becomes that feature's first consumer later.
- A speed-up on a single machine.
- Keeping a local-mode script: one mode per project.

# Approaches

| Approach                              | Trade-off                                                           | Picked |
|---------------------------------------|---------------------------------------------------------------------|--------|
| Fixed chunk count in the job function | Least code, no new mechanism; count is set at submission            | Yes    |
| Runtime expander with child tasks     | Adapts to data size; copies `map`'s group and finalize plumbing     | No     |
| Extend `map` in core                  | Best long-term API; core change, and `map` is per-row, CLIP batches | No     |

Model storage: a ClickHouse Object, not a job-scope cache directory — 5,130 floats need no disk
and no shared volume.

# Pipeline

```
load_dataset ─► select_train ─► select_infer ─► needed_tiles ─► embed_part × N ─► collect_vectors
                                                                                        │
                                              generate_report ◄─ predict ◄─ train ◄─────┘
```

| Task              | Change    | What it does                                                                                    |
|-------------------|-----------|-------------------------------------------------------------------------------------------------|
| `load_dataset`    | none      | Three Parquet splits into `dataset`                                                             |
| `select_train`    | none      | `train_per_class` train-split tiles per class                                                   |
| `select_infer`    | changed   | Takes `train_sample`; samples from tiles not in it                                              |
| `needed_tiles`    | new       | Filenames to embed: training sample, test split, inference sample                               |
| `embed_part`      | new       | Embeds the needed tiles where `cityHash64(filename, 2) % embed_chunks = chunk`; returns vectors |
| `collect_vectors` | new       | Concats the chunk Objects into `vectors`                                                        |
| `train`           | split out | Fits on the training vectors only; writes `model`                                               |
| `predict`         | split out | Reads `model`, scores test split and inference sample; writes `predictions`                     |
| `generate_report` | small     | Summary names the chunk count; sections unchanged                                               |

The job function builds the `embed_part` tasks in a loop and passes the list to `collect_vectors`.

# Job parameters

| Parameter         | Default | Range                                           |
|-------------------|---------|-------------------------------------------------|
| `train_per_class` | 100     | 1–1,195                                         |
| `infer_tiles`     | 5000    | 1–(27,000 − 10 × `train_per_class`), or `"all"` |
| `embed_chunks`    | 4       | 1–32                                            |

`"all"` now means every tile the model was not fitted on.

# Model Object

`model`, job scope, 10 rows:

| Column    | Type             | Content          |
|-----------|------------------|------------------|
| `label`   | `Int64`          | Class id         |
| `weights` | `Array(Float32)` | 512 coefficients |
| `bias`    | `Float64`        | Intercept        |

`predict` rebuilds the scores in numpy: softmax of `vectors · weightsᵀ + bias`; `predicted` is the
arg-max label, `confidence` the top probability. scikit-learn is imported by `train` only.

# Runner script

Follows `nyc_taxi_pipeline.sh`: require `AAICLICK_CH_URL` / `AAICLICK_SQL_URL`, migrate, start
`background`, then `run-job eurosat_landcover.eurosat_landcover_pipeline --progress "$@"`. It
starts `${WORKERS:-4}` execution workers, since a worker runs one task at a time.

# Other files

- `pyproject.toml`: depend on `aaiclick-client` only; re-lock.
- `__main__.py`: drop the `ajob_test` runner; match `nyc_taxi_pipeline`.
- `README.md`, `SPEC.md`: distributed mode, new pipeline, `--set` examples. "Why one embed task"
  becomes why a fixed chunk count.
- CI: `project-example.yaml` already gives this project ClickHouse and PostgreSQL.

# Calls made without asking

- Prediction stays in numpy, not SQL: a tiles × classes join is not in the Object API.
- Paging (`_pages`) is removed: a chunk is the memory bound, and `train` pulls only training rows.
- No thread cap on CLIP: correct on separate machines; on one machine workers contend for cores.

# Left to the builder

- How `collect_vectors` handles `embed_chunks = 1`.
- Wording of the report's summary lines.
