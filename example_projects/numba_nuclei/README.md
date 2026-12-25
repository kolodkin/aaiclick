Numba Nuclei
---

Finds and measures cell nuclei in 200 real microscope photos ([BBBC039](https://bbbc.broadinstitute.org/BBBC039), CC0) and scores the result against expert outlines, to show `foreach()` running custom compute that neither SQL nor NumPy fits. Each row of a `batches` Object lists `batch_size` photos, and `partition=1` turns every row into its own task. Separating touching nuclei takes a pixel loop in which every step depends on the earlier ones, so it is compiled by [numba](https://numba.pydata.org/). Every task runs in a fresh Python process and would compile it again; instead `compile_kernel` does it once into the global `numba` cache directory, and every batch, and every later run, loads it from there. ClickHouse then holds one row per nucleus and computes the statistics. The report gives accuracy, numba against plain Python, and kernel load times, and saves a picture of the detected nuclei to `tmp/nuclei.png`. Runs in distributed mode: ClickHouse + PostgreSQL servers named by `AAICLICK_CH_URL` / `AAICLICK_SQL_URL`, with `WORKERS` execution workers (default 4) on one machine; the first run downloads ~80 MB of photos into the global `bbbc039` cache directory.

```bash
AAICLICK_CH_URL=clickhouse://... AAICLICK_SQL_URL=postgresql+asyncpg://... ./numba_nuclei.sh

# 20 batches of 10 photos on 8 workers
WORKERS=8 ./numba_nuclei.sh --set batch_size=10
```

# Benchmark

Measured on one cloud VM: 4 vCPUs (Intel Xeon, 2.30 GHz), 15 GB RAM, Python 3.13, numba 0.68. ClickHouse 26.10, PostgreSQL 16 and the 4 execution workers all ran on that machine and shared its CPUs. Median of three runs:

| One photo (696×520)                   | Plain Python | numba  | Speedup |
|---------------------------------------|--------------|--------|---------|
| Pixel loop                            | 237 ms       | 5.3 ms | 44×     |
| Whole detection, with SciPy and NumPy | 253 ms       | 23 ms  | 11×     |

| All 200 photos                   | First run               | Later runs    |
|----------------------------------|-------------------------|---------------|
| Kernel, before the batches start | 1.2 s to compile        | 0.1 s to load |
| Whole job, 8 batches             | 20 s, with the download | 16–17 s       |

Most of the job time is starting 19 tasks, each in its own process, not computing.

See SPEC.md for design notes.
