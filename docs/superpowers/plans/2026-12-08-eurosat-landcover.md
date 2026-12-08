# EuroSAT Land-Cover Example Project Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task (project rule: plans execute inline). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local-mode example project, `example_projects/eurosat_landcover/`, that trains logistic
regression on CLIP vectors of n EuroSAT tiles per class, reports accuracy on the official test
split, and infers labels for a sample of the whole dataset (or all of it).

**Architecture:** One `@job` of six `@task`s. ClickHouse (embedded chdb) loads, samples, stores
vectors and predictions, and aggregates the report; Python only computes CLIP vectors and fits
and applies the classifier. Same layout and conventions as `example_projects/movie_plot_rag/`.

**Tech Stack:** aaiclick Object API + orchestration, CPU torch, transformers (CLIP ViT-B/32),
scikit-learn, Pillow, uv.

**Spec:** `docs/superpowers/specs/2026-12-08-eurosat-landcover-design.md`

## Global Constraints

- Follow `example_projects/CLAUDE.md` exactly: aaiclick API only — no `ch.query()` / `ch.command()`;
  README convention; markdown report to stdout via `Object.markdown()`; `@job` returns the
  report task; `scope="job"` names only for Objects that cross tasks.
- Repo `CLAUDE.md`: all imports at top of file; no `__all__`; `Literal` not enums; no history comments.
- Data URLs: `https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/{train,validation,test}/0.parquet`,
  loaded with `ch_settings={"max_http_get_redirects": 10}`.
- Class names in label order: Annual Crop, Forest, Herbaceous Vegetation, Highway, Industrial
  Buildings, Pasture, Permanent Crop, Residential Buildings, River, SeaLake.
- Params: `train_per_class` default 100, range 1–1,195; `infer_tiles` default 5000, range
  1–27,000 or `"all"`. Out of range → `ValueError` raised in the `@job` body, before any download.
- Test set: always the whole official test split (5,400 tiles).
- CLIP model `openai/clip-vit-base-patch32`; batches of 128; vectors L2-normalized; take
  `.pooler_output` when `get_image_features` returns an output object instead of a tensor.
- Classifier: `LogisticRegression(max_iter=3000, C=10)`. Confident disagreement: confidence > 0.95.
- Deterministic: same params → same report (seed 0 / fixed hash orderings).
- Each tile is embedded once (filenames are unique across all 27,000 tiles — verified).
- Image bytes are read only as base64: `Computed("String", "base64Encode(image.bytes)")`
  (direct `.data()` on the binary column raises `UnicodeDecodeError`).
- No chunking, `map`, or dynamic tasks for embedding.

## Review Focus

1. `infer_tiles` given as `0`, `27001`, `"ALL"`, or `"5000"` (string) → clear `ValueError` before any download; `"all"` alone is the string form accepted. — Task 1, Step 5.
2. `train_per_class=1195` (Pasture's whole train split) gives exactly 1,195 tiles in every class; `1196` is rejected. — Task 1, Step 5.
3. A tile that is in both the test split and the inference sample counts once in each report section, never twice within one. — Task 2, Step 4.
4. Running twice with the same params prints the same accuracy numbers and the same confident-disagreement filenames. — Task 3, Step 4.
5. Empty cases render: a class with no mistakes shows `-` for "most often mistaken for"; zero confident disagreements prints a "none" line instead of an empty table. — Task 3, Step 3 (tiny run makes these likely).

**Testing approach (decision):** example projects have no pytest suites; CI proves them by running
`<name>.sh` (`.github/workflows/project-example.yaml`). Each task is verified by running the
script with small params and checking its output; the bad-param checks are runs that must exit
non-zero with the expected message. No pytest files are added.

---

### Task 1: Project scaffold, loading and sampling

**Files:**
- Create: `example_projects/eurosat_landcover/pyproject.toml` (copy `movie_plot_rag/pyproject.toml`; name `eurosat-landcover`; dependencies `aaiclick`, `aaiclick-client`, `torch>=2.1.0`, `transformers>=4.40`, `scikit-learn>=1.4`, `pillow>=10.0`; keep its `[tool.uv.sources]` and `pytorch-cpu` index blocks unchanged)
- Create: `example_projects/eurosat_landcover/uv.lock` (`uv lock` in the project dir)
- Create: `example_projects/eurosat_landcover/.gitignore` (copy of `movie_plot_rag/.gitignore`)
- Create: `example_projects/eurosat_landcover/eurosat_landcover.sh` (copy `movie_plot_rag.sh`; header: local mode, no servers, first run downloads ~600 MB CLIP weights + ~175 MB Parquet; usage line `./eurosat_landcover.sh [--params '{"train_per_class": 400, "infer_tiles": "all"}']`; no Ollama text); `chmod +x`
- Create: `example_projects/eurosat_landcover/eurosat_landcover/__main__.py` (copy of `movie_plot_rag/__main__.py` with names changed)
- Create: `example_projects/eurosat_landcover/eurosat_landcover/constants.py`
- Create: `example_projects/eurosat_landcover/eurosat_landcover/models.py`
- Create: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py`
- Create: `example_projects/eurosat_landcover/eurosat_landcover/report.py` (stub this task, full in Task 3)

**Interfaces:**
- Produces in `constants.py`: `SPLIT_URLS: dict[Split, str]`, `Split = Literal["train", "validation", "test"]`,
  `CLASS_NAMES: list[str]`, `CLIP_MODEL = "openai/clip-vit-base-patch32"`, `EMBED_BATCH_SIZE = 128`,
  `MAX_TRAIN_PER_CLASS = 1195`, `TOTAL_TILES = 27000`, `CONFIDENT = 0.95`, `REDIRECTS = {"max_http_get_redirects": 10}`.
- Produces in `__init__.py`:
  - `@task async def load_dataset() -> Object` — columns `filename String`, `split String`,
    `label` (as loaded), `image` (as loaded); 27,000 rows; `name="dataset", scope="job"`.
    Per split: `create_object_from_url(url, columns=["image", "label", "filename"], format="Parquet", ch_settings=REDIRECTS)`,
    add `split` with `with_columns({"split": Computed("String", "'<split>'")})`, then one `concat`.
  - `@task async def select_train(dataset: Object, train_per_class: int) -> Object` — ten
    `dataset.view(where=f"split = 'train' AND label = {c}", order_by="cityHash64(filename)", limit=train_per_class)`
    joined with `concat(..., name="train_sample", scope="job")`.
  - `@task async def select_infer(dataset: Object, infer_tiles: int | None) -> Object` —
    `dataset.view(order_by="cityHash64(filename, 1)", limit=infer_tiles)` copied as
    `name="infer_sample", scope="job"` (`None` = all rows).
  - `def _validate(train_per_class: int, infer_tiles: int | Literal["all"]) -> int | None` —
    returns the infer limit (`None` for `"all"`); raises `ValueError` naming the param and its range.
  - `@job("eurosat_landcover") def eurosat_landcover_pipeline(train_per_class: int = 100, infer_tiles: int | Literal["all"] = 5000)`.
- Produces in `models.py`: Pydantic models added as later tasks need them (none required here).

- [ ] **Step 1: Write constants, `_validate`, the three tasks, and a stub `report` task**

  The stub `generate_report(dataset, train_sample, infer_sample)` prints
  `- Dataset: N tiles`, `- Training tiles: N` and a per-class count table of `train_sample`
  (`group_by("label").agg({"filename": "count"})` → `.markdown()`), and `- Inferred tiles: N`.
  The `@job` calls `_validate` first, then wires the tasks and returns the report task.

- [ ] **Step 2: Lock and run with small params**

  Run: `cd example_projects/eurosat_landcover && uv lock && ./eurosat_landcover.sh --params '{"train_per_class": 5, "infer_tiles": 50}'`
  Expected: exit 0; `Dataset: 27,000 tiles`; training count table shows 5 for each of labels 0–9; `Inferred tiles: 50`.

- [ ] **Step 3: Run with defaults (no params)**

  Run: `./eurosat_landcover.sh`
  Expected: exit 0; 100 per class; `Inferred tiles: 5,000`.

- [ ] **Step 4: Run `"all"`**

  Run: `./eurosat_landcover.sh --params '{"train_per_class": 5, "infer_tiles": "all"}'`
  Expected: `Inferred tiles: 27,000`.

- [ ] **Step 5: Boundaries and bad params (Review Focus 1, 2)**

  Run each; expected outcome in brackets:
  - `--params '{"train_per_class": 1195, "infer_tiles": 10}'` [exit 0; 1,195 in every class]
  - `--params '{"train_per_class": 1196}'` [non-zero; message names `train_per_class` and `1–1,195`]
  - `--params '{"train_per_class": 0}'` [non-zero; same message]
  - `--params '{"infer_tiles": 0}'`, `'{"infer_tiles": 27001}'`, `'{"infer_tiles": "ALL"}'`, `'{"infer_tiles": "5000"}'` [each non-zero; message names `infer_tiles` and `1–27,000 or "all"`]
  Each rejected run must fail within seconds (before any download).

- [ ] **Step 6: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "feat(examples): eurosat_landcover scaffold — load all splits, per-class train sample, infer sample"
```

---

### Task 2: Embedding, training and prediction

**Files:**
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/models.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/report.py` (stub prints the new counts)

**Interfaces:**
- Consumes: `dataset`, `train_sample`, `infer_sample` Objects from Task 1; constants.
- Produces:
  - `@task async def embed(dataset: Object, train_sample: Object, infer_sample: Object) -> Object` —
    the needed set is `train_sample`, `dataset.view(where="split = 'test'")` and `infer_sample`,
    concatenated then deduplicated with `group_by("filename").agg({c: GB_ANY for c in ("split", "label", "image")})`.
    Read `filename`, `split`, `label`, `png_b64` (base64 `Computed`) with `.data(orient=ORIENT_DICT)`,
    decode with Pillow, embed in batches of `EMBED_BATCH_SIZE` under `torch.no_grad()`, normalize,
    print `Embedded N tiles in Xs (openai/clip-vit-base-patch32)` (the run summary's embedding
    time — a printed line as in `movie_plot_rag`, not a report field), and write back with
    `create_object_from_value(records, name="vectors", scope="job", fields={"embedding": FieldSpec(type="Float32")})`.
    Columns: `filename`, `split`, `label` (UInt8), `embedding` (Array(Float32), 512).
  - `@task async def train_and_predict(vectors: Object, train_sample: Object, infer_sample: Object) -> Object` —
    pulls `vectors` and the two samples' `filename` lists into Python, fits on the train filenames,
    predicts for every `split == "test"` vector (role `"test"`) and every infer filename (role
    `"infer"`). Writes `predictions` (`name="predictions", scope="job"`) with columns `filename`,
    `role` (`"test" | "infer"`), `label`, `predicted`, `confidence` (Float64, top class probability).
    A tile in both sets gets one row per role.
  - `Role = Literal["test", "infer"]` and `ROLE_TEST`, `ROLE_INFER` in `constants.py`.

- [ ] **Step 1: Implement `embed` and `train_and_predict`; extend the stub report**

  The stub report adds: `- Embedded tiles: N` (`vectors` row count),
  `- Test predictions: N`, `- Infer predictions: N`, and a raw test accuracy line computed in
  ClickHouse: `predictions.view(where="role = 'test'").with_columns({"correct": Computed("UInt8", "predicted = label")})["correct"].mean()`.

- [ ] **Step 2: Run small**

  Run: `./eurosat_landcover.sh --params '{"train_per_class": 5, "infer_tiles": 50}'`
  Expected: exit 0; embedded tiles between 5,400 and 5,500; test predictions 5,400; infer
  predictions 50; test accuracy roughly 65–75% (spike: 72% at 5/class).

- [ ] **Step 3: Run defaults**

  Run: `./eurosat_landcover.sh`
  Expected: exit 0; test accuracy roughly 89–92% (spike: 90.4% at 100/class); embedded tiles
  about 10,000; total time about 5 minutes on 4 cores (first run adds the downloads).

- [ ] **Step 4: Overlap check (Review Focus 3)**

  Run: `./eurosat_landcover.sh --params '{"train_per_class": 5, "infer_tiles": "all"}'`
  Expected: embedded tiles exactly 27,000 (not 27,050 or 32,400); test predictions 5,400; infer
  predictions 27,000.

- [ ] **Step 5: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "feat(examples): eurosat_landcover — CLIP vectors once per tile, logistic regression predictions"
```

---

### Task 3: Markdown report

**Files:**
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/report.py`
- Modify: `example_projects/eurosat_landcover/eurosat_landcover/__init__.py` (report wiring only)

**Interfaces:**
- Consumes: `predictions`, `vectors`, `train_sample` Objects; `CLASS_NAMES`, `CONFIDENT`, `CLIP_MODEL`.
- Produces: `@task async def generate_report(train_sample: Object, vectors: Object, predictions: Object, train_per_class: int) -> None` — the `@job`'s return value.

Class names come from a small Object `create_object_from_value([{"label": i, "name": n} for i, n in enumerate(CLASS_NAMES)])`
joined on `label` (and on `predicted` via `left_on`/`right_on`). Every count, mean and group runs
in ClickHouse; Python only picks each class's most frequent wrong prediction from the ≤100-row
confusion table and formats.

- [ ] **Step 1: Implement the report**

  Sections and content (headings exactly):
  - `## EuroSAT Land-Cover Classification`
  - `### Run summary` — bullets: training tiles `N (n per class, train split)`, test tiles
    `5,400 (test split)`, inferred tiles, embedded tiles, model `openai/clip-vit-base-patch32 + logistic regression`.
  - `### Test accuracy` — `- **Accuracy**: 93.4% (5,044 / 5,400)` style line, then a table
    `class | tiles | accuracy | most often mistaken for` (the last as `Name (count)`, or `-`).
  - `### Inference` — bullets: agreement with dataset label, disagreements, confident
    disagreements (> 0.95); table `class | labelled | predicted | difference` (signed);
    `#### Top confused pairs` table `labelled as | predicted as | tiles` (top 5);
    `#### Possible label errors` — up to 10 confident disagreements `filename | labelled as | predicted as | confidence`,
    or the line `- None above 0.95 confidence.`

- [ ] **Step 2: Run with the spike's params and compare**

  Run: `./eurosat_landcover.sh --params '{"train_per_class": 400, "infer_tiles": "all"}'`
  Expected: exit 0; test accuracy within a point of 93.4%; inference agreement within a point of
  93.4%; River and Permanent Crop among the three weakest classes; top pairs include
  Permanent Crop → Annual Crop and River → Highway.

- [ ] **Step 3: Empty-case rendering (Review Focus 5)**

  Run: `./eurosat_landcover.sh --params '{"train_per_class": 1, "infer_tiles": 20}'`
  Expected: exit 0; every table renders; any class with no mistakes shows `-`; if no confident
  disagreements, the `- None above 0.95 confidence.` line appears instead of an empty table.

- [ ] **Step 4: Determinism (Review Focus 4)**

  Run the Step 3 command twice, saving output to `tmp/run1.txt` and `tmp/run2.txt`, then
  `diff <(grep -v "Embedded" tmp/run1.txt) <(grep -v "Embedded" tmp/run2.txt)`.
  Expected: no differences (only the timing line may differ).

- [ ] **Step 5: Commit**

```bash
git add example_projects/eurosat_landcover
git commit -m "feat(examples): eurosat_landcover markdown report"
```

---

### Task 4: Docs, CI wiring, final runs

**Files:**
- Create: `example_projects/eurosat_landcover/README.md` — setext title `EuroSAT Land-Cover Classification`, one paragraph (what it does, the data, that ClickHouse holds data/vectors/report while Python embeds and fits, local mode), run block with defaults plus the `{"train_per_class": 400, "infer_tiles": "all"}` example, closing line `See SPEC.md for design notes.`
- Create: `example_projects/eurosat_landcover/SPEC.md` — setext title, `#` sections: why logistic regression in Python (the spec's approaches table, labelled "measured during design on one seeded sample"), why ClickHouse tables not Storage Objects, why one embed task (no chunking), the base64 read.
- Modify: `docs/user_guide/example_projects.md` — table row `| EuroSAT Land-Cover | Local |` (alphabetical) and a `=== "EuroSAT Land-Cover"` tab including `example_projects/eurosat_landcover/README.md`.
- Modify: `.github/workflows/project-example.yaml` — add `eurosat_landcover` to `options`.
- Modify: `.github/workflows/run-all-projects.yaml` — add job `eurosat-landcover` with `project: eurosat_landcover`.
- Modify: `docs/designs/future.md` — new section `## Binary-Safe Object Data` (chdb client decodes `String` columns as UTF-8, so `.data()` on binary content such as PNG bytes raises `UnicodeDecodeError`; workaround `base64Encode` in a `Computed` column, used by `eurosat_landcover`).

Docs follow the `markdown-style` skill (README is exempt as an example-project README per `example_projects/CLAUDE.md`).

- [ ] **Step 1: Write README, SPEC.md, the docs tab, future.md entry, and the CI entries**

- [ ] **Step 2: Check docs build references**

  Run: `uv run --frozen --extra docs mkdocs build --strict 2>&1 | tail -5`
  Expected: build succeeds; the EuroSAT tab renders the README.

- [ ] **Step 3: Final runs**

  Run: `./eurosat_landcover.sh` and `./eurosat_landcover.sh --params '{"train_per_class": 400, "infer_tiles": "all"}'`
  Expected: both exit 0 with full reports; defaults ≈ 90% test accuracy, the second ≈ 93%.

- [ ] **Step 4: Lint**

  Run: `uv run --frozen ruff check example_projects/eurosat_landcover && uv run --frozen ruff format --check example_projects/eurosat_landcover`
  Expected: clean.

- [ ] **Step 5: Commit, push, check CI**

```bash
git add example_projects/eurosat_landcover docs .github
git commit -m "docs(examples): eurosat_landcover README, SPEC, docs tab, CI wiring"
git push -u origin ccr-08a265d3-1soc2m
```
  Then run the `check-pr` skill if a PR exists for the branch.

- [ ] **Step 6: Remove spec and plan (repo rule once implemented)**

  Delete `docs/superpowers/specs/2026-12-08-eurosat-landcover-design.md` and this plan; grep for
  references to either and fix them; commit `docs: remove implemented eurosat_landcover spec and plan`.
