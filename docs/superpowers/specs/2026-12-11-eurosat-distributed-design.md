EuroSAT Land-Cover — Distributed Variant
---

# Intent

Convert `example_projects/eurosat_landcover` from local to distributed mode so it shows what
scale-out looks like for an ML job: the slow step fans out across workers, and the trained model
is a table any worker can read. On one 4-core machine the run is no faster; the job graph and the
separate train / predict steps are the point.

# Goals

- Training and inference are separate tasks joined by a model file in the job cache.
- `embed` (~90% of run time) runs as parallel tasks, one per chunk.
- Inference never scores a tile the model was fitted on.
- CLIP weights are downloaded once and shared by every `embed_part` task and every later job.

# Non-goals

- A cache volume for container runners: the script uses the subprocess runner, where the cache
  is a folder under `~/.aaiclick`.
- A model that outlives the job: the job cache is removed when the job ends.
- A speed-up on a single machine.
- Keeping a local-mode script: one mode per project.

# Approaches

| Approach                              | Trade-off                                                           | Picked |
|---------------------------------------|---------------------------------------------------------------------|--------|
| Fixed chunk count in the job function | Least code, no new mechanism; count is set at submission            | Yes    |
| Runtime expander with child tasks     | Adapts to data size; copies `map`'s group and finalize plumbing     | No     |
| Extend `map` in core                  | Best long-term API; core change, and `map` is per-row, CLIP batches | No     |

Model storage: a file in the job cache, picked over a ClickHouse Object to show the cache
between tasks. The Object needs no shared volume across machines; the file does.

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
| `train`           | split out | Fits on the training vectors only; writes `model.npz`                                           |
| `predict`         | split out | Reads `model.npz`, scores test split and inference sample; writes `predictions`                 |
| `generate_report` | small     | Summary names the chunk count; sections unchanged                                               |

The job function builds the `embed_part` tasks in a loop and passes the list to `collect_vectors`.

# CLIP weights cache

`embed_part` keeps what `embed` has today: `cache: GlobalCache = GlobalCache("clip")`
(`docs/user_guide/orchestration/runners.md` "Cache directories") and loads the model and the
processor with `cache_dir=cache.path` and `use_safetensors=True` — the global cache is writable
by every task, so pickled weights are not loaded from it. Chunks that start cold at the same time
rely on Hugging Face's own download lock.

# Job parameters

| Parameter         | Default | Range                                           |
|-------------------|---------|-------------------------------------------------|
| `train_per_class` | 100     | 1–1,195                                         |
| `infer_tiles`     | 5000    | 1–(27,000 − 10 × `train_per_class`), or `"all"` |
| `embed_chunks`    | 4       | 1–32                                            |

`"all"` now means every tile the model was not fitted on.

# Model file

`train` and `predict` both declare `cache: JobCache = JobCache("model")`
(`docs/user_guide/orchestration/runners.md` "Cache directories").

- `train` writes `model.npz` with `numpy.savez` — `classes`, `coef` (10 × 512), `intercept` —
  under a temporary name, then renames it. It returns the file name, which `predict` takes as an
  argument, so `predict` waits for it.
- `predict` loads it with `allow_pickle=False` and rebuilds the scores in numpy: softmax of
  `vectors · coefᵀ + intercept`; `predicted` is the arg-max class, `confidence` the top
  probability. A missing file raises an error naming `train`.
- scikit-learn is imported by `train` only. Raw arrays, not a pickled estimator: every task of
  the deployment can write the cache.

The folder is removed after the job ends, and it is shared across machines only where an
operator mounted a cache volume; the script runs every worker on one host.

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
- Confirm `openai/clip-vit-base-patch32` ships safetensors weights; if not, say so before loading
  the pickled file.
