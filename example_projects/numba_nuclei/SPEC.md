Numba Nuclei — Design Notes
---

# Why numba

The kernel visits pixels from brightest to dimmest and grows regions outward.
Where two regions meet, it merges them only if one is tiny or barely a peak of
its own. That decision needs the regions as every earlier pixel left them.

- **NumPy, pandas**: an array operation computes all elements from the same
  input. Here each element changes the input of the next.
- **ClickHouse**: `arrayFold` and `WITH RECURSIVE` can carry state from step to
  step, but pay a per-step overhead; a photo takes tens of thousands of steps.
- **scikit-image**: its compiled watershed is a close relative and the better
  choice when its merge rule fits. Numba is for when the rule is your own.

# What runs where

| Step                               | Runs in      |
|------------------------------------|--------------|
| Blur, threshold, sort              | SciPy, NumPy |
| Separate touching nuclei           | numba        |
| Counts, medians, ranking of photos | ClickHouse   |

Only the middle step gains from numba, so the report times it alone and
together with the rest.

# Batches

One row per photo would start 200 processes for a few milliseconds of work
each. A row that lists 25 photos makes the start-up cost matter less, and
keeps the photos themselves out of ClickHouse. The dataset is still small: a
single process would finish sooner than the task start-ups take. The pattern
pays off as photos or per-photo work grow.

# Cache directories

| Folder    | Scope  | Holds                                    |
|-----------|--------|------------------------------------------|
| `numba`   | Global | The compiled kernel                      |
| `bbbc039` | Global | The two zip files, verified by checksum  |
| `results` | Job    | One JSON file per batch, until collected |

- The framework injects cache folders into tasks, not into `foreach`
  callbacks, so `compile_kernel` passes the paths on.
- Workers must share the folders: one machine, or a mounted cache volume.
- Numba's cache files are executable code. Share the global cache only with
  jobs you trust.

# Accuracy

The three thresholds in `kernel.py` were tuned on 50 of the 200 photos. The
misses are mostly nuclei that touch without a visible dip in brightness.

Dataset citation: image set BBBC039v1, Caicedo et al. 2018, available from the
Broad Bioimage Benchmark Collection (Ljosa et al., Nature Methods, 2012).
