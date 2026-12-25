Numba Mandelbrot
---

Renders a 4096×4096 image of the Mandelbrot set (a fractal: each pixel counts how many times `z = z² + c` can repeat before it diverges) to show `foreach()` fanning out heavy compute. Each row of a `tiles` Object describes one batch of work, a 1024×1024 tile, and `partition=1` turns every row into its own task. The per-pixel loop is compiled by [numba](https://numba.pydata.org/); every task runs in a fresh Python process, so without a shared cache each one would compile it again. Instead `compile_kernel` compiles it once into the global `numba` cache directory, and every tile task, and every later run, loads it from there. Tiles are handed over as files in the job's cache directory; the report compares numba with plain Python on a small sample, lists compile, load and render times, and saves the image to `tmp/mandelbrot.png`. Runs in distributed mode: ClickHouse + PostgreSQL servers named by `AAICLICK_CH_URL` / `AAICLICK_SQL_URL`, with `WORKERS` execution workers (default 4) on one machine.

```bash
AAICLICK_CH_URL=clickhouse://... AAICLICK_SQL_URL=postgresql+asyncpg://... ./numba_mandelbrot.sh

# 64 tiles (8×8) on 8 workers
WORKERS=8 ./numba_mandelbrot.sh --set grid=8
```
