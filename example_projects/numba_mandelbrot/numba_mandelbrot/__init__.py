"""
Numba Mandelbrot - foreach() over Batches of Compute

Each row of the ``tiles`` Object is one batch of work, and ``foreach`` with
``partition=1`` runs each in its own task. The numba kernel is compiled once
into the global cache directory and loaded from there by every tile task.

Usage (distributed mode — ClickHouse + PostgreSQL, several execution workers):
    ./numba_mandelbrot.sh --set grid=8
"""

import time
from pathlib import Path

import numpy as np

from aaiclick import create_object_from_value
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, JobCache, foreach, job, task

from .kernel import Prepared, Speedup, load_kernel
from .report import generate_report

LEFT, TOP, SPAN = -2.25, -1.5, 3.0  # the square of the complex plane to draw
MAX_ITER = 1000
SAMPLE_PX = 256  # the whole picture at a size plain Python finishes in seconds


@task
async def make_tiles(grid: int) -> Object:
    """One row per tile: its place in the grid and its top-left point."""
    cells = [(row, col) for row in range(grid) for col in range(grid)]
    return await create_object_from_value(
        {
            "tile_row": [row for row, _ in cells],
            "tile_col": [col for _, col in cells],
            "x0": [LEFT + col * SPAN / grid for _, col in cells],
            "y0": [TOP + row * SPAN / grid for row, _ in cells],
        },
        aai_id=True,  # a stable order, so the foreach partitions are disjoint
    )


@task
async def compile_kernel(kernels: GlobalCache = GlobalCache("numba"), tiles: JobCache = JobCache("tiles")) -> Prepared:
    """Compile the kernel once, before the fan-out.

    Cache folders are injected into tasks, not into ``foreach`` callbacks, so
    their paths travel to ``render_tile`` in the result.
    """
    kernel = load_kernel(str(kernels.path))
    return Prepared(
        kernel_dir=str(kernels.path), tiles_dir=str(tiles.path), cache_hit=kernel.cache_hit, seconds=kernel.seconds
    )


def render_tile(row: dict, prepared: Prepared, grid: int, tile_px: int) -> None:
    """``foreach`` callback: render one tile and save it with its timings."""
    kernel = load_kernel(prepared["kernel_dir"])
    started = time.perf_counter()
    counts = kernel.escape_counts(row["x0"], row["y0"], SPAN / (grid * tile_px), tile_px, MAX_ITER)
    np.savez(
        Path(prepared["tiles_dir"]) / f"{row['tile_row']}_{row['tile_col']}.npz",
        counts=counts,
        cache_hit=kernel.cache_hit,
        load_seconds=kernel.seconds,
        render_seconds=time.perf_counter() - started,
    )


@task
async def measure_speedup(rendered: None, prepared: Prepared) -> Speedup:
    """Time the kernel with and without numba on a small copy of the whole picture.

    Takes the ``foreach`` result so it runs after every tile, with the CPU to itself.
    """
    kernel = load_kernel(prepared["kernel_dir"]).escape_counts
    args = (LEFT, TOP, SPAN / SAMPLE_PX, SAMPLE_PX, MAX_ITER)
    started = time.perf_counter()
    python_counts = kernel.py_func(*args)
    python_done = time.perf_counter()
    numba_counts = kernel(*args)
    numba_done = time.perf_counter()
    if not np.array_equal(python_counts, numba_counts):
        raise RuntimeError("numba and plain Python computed different pixels")
    return Speedup(sample_px=SAMPLE_PX, python_seconds=python_done - started, numba_seconds=numba_done - python_done)


@job("numba_mandelbrot")
def numba_mandelbrot(grid: int = 4, tile_px: int = 1024):
    """
    Render the Mandelbrot set as ``grid`` x ``grid`` tiles, one task per tile.

    Args:
        grid: Tiles per side.
        tile_px: Pixels per tile side.
    """
    if grid < 1 or tile_px < 1:
        raise ValueError(f"grid and tile_px must be at least 1, got {grid} and {tile_px}")
    prepared = compile_kernel()
    rendered = foreach(
        render_tile,
        make_tiles(grid=grid),
        partition=1,
        kwargs={"prepared": prepared, "grid": grid, "tile_px": tile_px},
    )
    speedup = measure_speedup(rendered=rendered, prepared=prepared)
    return generate_report(rendered=rendered, prepared=prepared, speedup=speedup, grid=grid, max_iter=MAX_ITER)
