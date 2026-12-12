# EuroSAT Land-Cover Distributed Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert `example_projects/eurosat_landcover` to distributed mode with a fanned-out embed step and a trained model handed from `train` to `predict` through the job cache.

**Architecture:** The job function builds `embed_chunks` static `embed_part` tasks, each embedding its hash slice of the needed tiles; `collect_vectors` concats them. `train` writes `model.npz` into `JobCache("model")`; `predict` loads it and scores in numpy. The script starts several execution workers against ClickHouse + PostgreSQL.

**Tech Stack:** aaiclick Object API and orchestration (`job`, `task`, `GlobalCache`, `JobCache`), numpy, scikit-learn, torch + transformers (CLIP), bash.

**Spec:** `docs/superpowers/specs/2026-12-11-eurosat-distributed-design.md`

## Global Constraints

- Example projects use the Object API only — no raw ClickHouse calls (`example_projects/CLAUDE.md`).
- All imports at the top of the file; no `__all__`; no history comments (`CLAUDE.md`).
- One deployment mode per script: distributed, following `example_projects/nyc_taxi_pipeline/nyc_taxi_pipeline.sh`.
- README keeps the one-paragraph convention; design rationale goes in `SPEC.md`; both follow the `markdown-style` skill.
- Example projects sit outside the V-model: no `req` markers, no test files. Each task is proved by running the project.
- Job parameters: `train_per_class` 1–1,195 (default 100); `infer_tiles` 1–(27,000 − 10 × `train_per_class`) or `"all"` (default 5000); `embed_chunks` 1–32 (default 4).
- Chunk rule: `cityHash64(filename, 2) % embed_chunks = chunk`.
- Model file: `model.npz` in `JobCache("model")` with arrays `classes`, `coef` (10 × 512), `intercept`; loaded with `allow_pickle=False`.

## Review Focus

- `infer_tiles` above the tiles left after removing the training sample (e.g. 26,500 with `train_per_class=100`): rejected at job creation with the real upper bound, not a short sample later.
- `embed_chunks` given as `true`, `0`, `33` or `"4"` through `--set`: rejected at job creation.
- `predict` with no `model.npz` (a task re-run after the job cache was swept): an error that names `train`, not a bare `FileNotFoundError` from numpy.
- Fewer workers than chunks (`WORKERS=1`, `embed_chunks=4`): the job still completes, chunks run in turn.
- A test-split tile that is also in the inference sample: embedded once, two prediction rows (one per role).

---

### Task 1: Fan out the embed step

**Files:**
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/constants.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/report.py` (summary line only)

**Interfaces:**
- Produces:
  - `MAX_EMBED_CHUNKS = 32` in `constants.py`.
  - `_validate(train_per_class: int, infer_tiles: int | Literal["all"], embed_chunks: int) -> int | None` — returns the inference row limit, `None` for `"all"`.
  - `select_infer(dataset: Object, train_sample: Object, infer_tiles: int | None) -> Object` — `infer_sample`, drawn from tiles not in `train_sample`.
  - `needed_tiles(dataset: Object, train_sample: Object, infer_sample: Object) -> Object` — single-column filenames: training sample, test split, inference sample; named `needed`, job scope.
  - `embed_part(dataset: Object, needed: Object, chunk: int, chunks: int, cache: GlobalCache = GlobalCache("clip")) -> Object` — columns `filename`, `split`, `label`, `embedding` (`Array(Float32)`).
  - `collect_vectors(parts: list[Object]) -> Object` — `vectors`, job scope.
  - `generate_report(..., embed_chunks: int)` — one more keyword.

- [ ] **Step 1: Extend `_validate` with `embed_chunks` and the new `infer_tiles` bound**

Bound for `infer_tiles` is `TOTAL_TILES - len(CLASS_NAMES) * train_per_class`. `embed_chunks` gets the same bool / int / range check as `train_per_class`, against `MAX_EMBED_CHUNKS`.

- [ ] **Step 2: Check the validation**

Run from `example_projects/eurosat_landcover`:

```bash
uv run python -c "
from eurosat_landcover import _validate
assert _validate(100, 'all', 4) is None
assert _validate(100, 26000, 1) == 26000
for bad in [(100, 26001, 4), (100, 5000, 0), (100, 5000, 33), (100, 5000, True), (100, 5000, '4')]:
    try: _validate(*bad)
    except ValueError: continue
    raise SystemExit(f'accepted {bad}')
print('ok')"
```

Expected: `ok`

- [ ] **Step 3: Change `select_infer`, add `needed_tiles`, `embed_part`, `collect_vectors`; remove `embed`, `_pages`, `_filenames`, `_PAGE_ROWS`**

- `select_infer` excludes the training tiles with `with_isin("filename", train_sample["filename"], ...)` and `where=... = 0`, before the hash-ordered `limit`.
- `embed_part` reads its whole slice in one `.data(orient=ORIENT_DICT)` call: the chunk is the memory bound. It keeps the CLIP loading lines and the timing print from `embed`, naming the chunk (`chunk 2/4`).
- `collect_vectors` uses `concat` for two or more parts and `copy` for one, both with `name="vectors", scope="job"`.

- [ ] **Step 4: Rewire the job function**

`eurosat_landcover_pipeline(train_per_class=100, infer_tiles=5000, embed_chunks=4)`: `select_infer` now takes `train_sample`; build `[embed_part(dataset=dataset, needed=needed, chunk=i, chunks=embed_chunks) for i in range(embed_chunks)]` and pass the list to `collect_vectors`. `train_and_predict` stays for now. Pass `embed_chunks` to `generate_report`, whose "Embedded tiles" line becomes `- Embedded tiles: N (each once, in K chunks)`.

- [ ] **Step 5: Run in local mode**

```bash
./eurosat_landcover.sh --params '{"train_per_class": 20, "infer_tiles": 300, "embed_chunks": 3}'
```

Expected: exit 0; three `Embedded ... chunk i/3` lines whose counts add up to the report's "Embedded tiles"; "Training tiles: 200"; "Inferred tiles: 300".

- [ ] **Step 6: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "eurosat_landcover: embed in parallel chunks, keep training tiles out of inference"
```

### Task 2: Split train and predict around a job-cache model file

**Files:**
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/constants.py`

**Interfaces:**
- Consumes: `vectors`, `train_sample`, `infer_sample` Objects from Task 1.
- Produces:
  - `MODEL_FILE = "model.npz"` in `constants.py`.
  - `_probabilities(vectors: np.ndarray, coef: np.ndarray, intercept: np.ndarray) -> np.ndarray` — row-wise softmax of `vectors @ coef.T + intercept`.
  - `train(vectors: Object, train_sample: Object, cache: JobCache = JobCache("model")) -> str` — returns `MODEL_FILE`.
  - `predict(vectors: Object, infer_sample: Object, model_file: str, cache: JobCache = JobCache("model")) -> Object` — `predictions`, same columns as today (`filename`, `role`, `label`, `predicted`, `confidence`).

- [ ] **Step 1: Write `_probabilities` and `train`**

- `train` reads only the training rows: `vectors.with_isin("filename", train_sample["filename"], ...)` filtered to 1.
- After fitting `LogisticRegression(max_iter=3000, C=10)`, assert the file format reproduces the estimator before saving:

```python
assert np.allclose(_probabilities(x, clf.coef_, clf.intercept_), clf.predict_proba(x), atol=1e-6)
```

- Save with `np.savez` to a temporary name ending in `.npz` inside `cache.path`, then `rename` to `MODEL_FILE`.

- [ ] **Step 2: Write `predict`**

- Missing file: `raise FileNotFoundError(f"{path} is missing: the job cache was emptied; re-run train")`.
- `np.load(path, allow_pickle=False)`.
- Roles as today: `ROLE_TEST` = rows with `split = 'test'`, `ROLE_INFER` = rows whose filename is in `infer_sample`; each read from `vectors` with a filter in ClickHouse, scored with `_probabilities`, `confidence` rounded to 4 places.

- [ ] **Step 3: Rewire the job function and delete `train_and_predict`**

`model_file = train(vectors=vectors, train_sample=train_sample)` then `predict(vectors=vectors, infer_sample=infer_sample, model_file=model_file)`. `scikit-learn` stays imported at the top of the file; only `train` uses it.

- [ ] **Step 4: Run in local mode**

```bash
./eurosat_landcover.sh --params '{"train_per_class": 20, "infer_tiles": 300, "embed_chunks": 3}'
```

Expected: exit 0; the report's test accuracy is between 75% and 95%; "Test tiles" equals the test split's row count; "Inferred tiles: 300"; no `AssertionError`.

- [ ] **Step 5: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "eurosat_landcover: train writes the model to the job cache, predict reads it"
```

### Task 3: Convert the runner to distributed mode

**Files:**
- Modify: `example_projects/eurosat_landcover/eurosat_landcover.sh`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__main__.py`
- Modify: `example_projects/eurosat_landcover/pyproject.toml`, `uv.lock`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py` (module docstring only)

**Interfaces:**
- Consumes: `eurosat_landcover.eurosat_landcover_pipeline` from Tasks 1–2.
- Produces: `./eurosat_landcover.sh [--set KEY=VALUE ...]`, env `WORKERS` (default 4).

- [ ] **Step 1: Rewrite the script after `nyc_taxi_pipeline.sh`**

Same shape: require both URLs, `migrate upgrade head`, `background start`, then `${WORKERS:-4}` `execution-worker start` processes in a loop with their pids collected for the `trap`, then `run-job eurosat_landcover.eurosat_landcover_pipeline --progress "$@"`. No `--timeout`: a cold run downloads ~775 MB. Header comment names distributed mode and the downloads.

- [ ] **Step 2: `__main__.py` and `pyproject.toml`**

`__main__.py` registers the job the way `nyc_taxi_pipeline/__main__.py` does; drop `ajob_test`, `argparse`, `json`. `pyproject.toml` depends on `aaiclick-client` only (drop `aaiclick` and its source line); run `uv lock`.

- [ ] **Step 3: Run distributed**

```bash
claudeai/run.sh --clickhouse --postgres && . claudeai/env.sh
example_projects/eurosat_landcover/eurosat_landcover.sh --set train_per_class=20 --set infer_tiles=300
```

Expected: exit 0; the progress table shows four `embed_part` tasks, with more than one RUNNING at the same time; `train` then `predict` COMPLETED.

- [ ] **Step 4: Run the Review Focus cases**

```bash
example_projects/eurosat_landcover/eurosat_landcover.sh --set infer_tiles=26500          # exits non-zero, names 26,000
example_projects/eurosat_landcover/eurosat_landcover.sh --set embed_chunks=33            # exits non-zero, names 1–32
WORKERS=1 example_projects/eurosat_landcover/eurosat_landcover.sh --set train_per_class=20 --set infer_tiles=300   # exit 0
```

In the last run's report, "Embedded tiles" is below "Test tiles" + "Inferred tiles" + "Training tiles" whenever the inference sample holds test-split tiles: each tile is embedded once.

- [ ] **Step 5: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "eurosat_landcover: run in distributed mode with several workers"
```

### Task 4: Docs and cleanup

**Files:**
- Modify: `example_projects/eurosat_landcover/README.md`, `SPEC.md`
- Delete: `docs/superpowers/specs/2026-12-11-eurosat-distributed-design.md`, `docs/superpowers/plans/2026-12-11-eurosat-distributed.md`

- [ ] **Step 1: README**

One paragraph, as now: distributed mode with the two URLs, parallel embed chunks, model handed over through the job cache, `"all"` means every tile not trained on. Code block: the plain run with both env vars, and one `--set` example with `embed_chunks` and `WORKERS`.

- [ ] **Step 2: SPEC.md**

Update the pipeline diagram and stage table to the nine tasks. Replace "Why one embed task" with "Why a fixed chunk count" and "Why ClickHouse tables, not Storage Objects" stays. Add "Why the model is a file in the job cache": shows the cache between tasks; raw arrays, not a pickle; removed with the job; needs a cache volume once workers are on several machines. Note that workers on one machine share the CPU cores, so chunks add no speed there.

- [ ] **Step 3: Lint and re-run**

```bash
uv run ruff check example_projects/eurosat_landcover && uv run ruff format --check example_projects/eurosat_landcover
example_projects/eurosat_landcover/eurosat_landcover.sh
```

Expected: ruff clean; exit 0 with the default parameters.

- [ ] **Step 4: Remove the spec and plan, commit, push**

```bash
git rm docs/superpowers/specs/2026-12-11-eurosat-distributed-design.md docs/superpowers/plans/2026-12-11-eurosat-distributed.md
git add example_projects/eurosat_landcover
git commit -m "eurosat_landcover: docs for the distributed variant"
git push -u origin claude/serene-bohr-rm24dj
```
