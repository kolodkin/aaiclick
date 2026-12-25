"""
Numba Nuclei - foreach() over Batches of Microscope Photos

Finds and measures cell nuclei in 200 real photos (BBBC039) and scores the
result against expert outlines.

- Batches with foreach (each row lists the photos of one batch, partition=1
  runs each row in its own task)
- Custom Pixel Loop in numba (every step depends on the earlier ones, so
  NumPy cannot express it)
- Global Cache (compiled kernel, downloaded photos), Job Cache (batch results)
- SQL-side Statistics (one row per nucleus and per photo in ClickHouse)

Usage (distributed mode — ClickHouse + PostgreSQL, several execution workers):
    ./numba_nuclei.sh --set batch_size=10
"""

import json
import os
import time
from pathlib import Path

import numpy as np

from aaiclick import create_object_from_value
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, JobCache, foreach, job, task

from .dataset import download, load_outlines, load_photo, photo_names
from .kernel import find_nuclei, load_kernel
from .models import Prepared, Speedup
from .report import generate_report


@task
async def fetch_photos(photos: GlobalCache = GlobalCache("bbbc039")) -> str:
    """Download the dataset unless an earlier run did; returns its folder."""
    download(photos.path)
    return str(photos.path)


@task
async def make_batches(photos_dir: str, batch_size: int) -> Object:
    """One row per batch, listing its photos."""
    names = photo_names(Path(photos_dir))
    batches = [names[i : i + batch_size] for i in range(0, len(names), batch_size)]
    return await create_object_from_value(
        {"batch": list(range(len(batches))), "photos": batches},
        aai_id=True,  # a stable order, so the foreach partitions are disjoint
    )


@task
async def compile_kernel(
    kernels: GlobalCache = GlobalCache("numba"), results: JobCache = JobCache("results")
) -> Prepared:
    """Compile the kernel once, before the fan-out.

    Cache folders are injected into tasks, not into ``foreach`` callbacks, so
    their paths travel to ``process_batch`` in the result.
    """
    kernel = load_kernel(str(kernels.path))
    return Prepared(
        kernel_dir=str(kernels.path), results_dir=str(results.path), cache_hit=kernel.cache_hit, seconds=kernel.seconds
    )


def _matched(labels: np.ndarray, count: int, outlines: np.ndarray, experts: int) -> np.ndarray:
    """Per found nucleus: 1 if it covers an expert's nucleus with over half of their joint area in common."""
    pairs = np.bincount((outlines * (count + 1) + labels).ravel(), minlength=(experts + 1) * (count + 1))
    overlap = pairs.reshape(experts + 1, count + 1)
    joint = overlap.sum(axis=1)[:, None] + overlap.sum(axis=0)[None] - overlap
    return (overlap[1:, 1:] > joint[1:, 1:] / 2).any(axis=0).astype(int)


def process_batch(row: dict, prepared: Prepared, photos_dir: str) -> None:
    """``foreach`` callback: find, measure and score the nuclei of one batch of photos."""
    kernel = load_kernel(prepared["kernel_dir"])
    started = time.perf_counter()
    nuclei = {"photo": [], "area": [], "brightness": [], "matched": []}
    photos = {"photo": [], "experts": [], "found": [], "matched": []}
    loop_seconds = 0.0
    for name in row["photos"]:
        photo = load_photo(Path(photos_dir), name)
        labels, count, seconds = find_nuclei(photo, kernel.grow_nuclei)
        outlines, experts = load_outlines(Path(photos_dir), name)
        matched = _matched(labels, count, outlines, experts)
        area = np.bincount(labels.ravel())[1:]
        brightness = np.bincount(labels.ravel(), weights=photo.ravel())[1:] / area
        nuclei["photo"] += [name] * count
        nuclei["area"] += area.tolist()
        nuclei["brightness"] += brightness.tolist()
        nuclei["matched"] += matched.tolist()
        photos["photo"].append(name)
        photos["experts"].append(experts)
        photos["found"].append(count)
        photos["matched"].append(int(matched.sum()))
        loop_seconds += seconds
    batch = {
        "batch": [row["batch"]],
        "photos": [len(row["photos"])],
        "kernel": ["cached" if kernel.cache_hit else "compiled"],
        "load_ms": [round(kernel.seconds * 1000, 1)],
        "loop_ms": [round(loop_seconds * 1000, 1)],
        "total_ms": [round((time.perf_counter() - started) * 1000, 1)],
    }
    target = Path(prepared["results_dir"]) / f"{row['batch']}.json"
    part = target.with_suffix(".part")
    part.write_text(json.dumps({"nuclei": nuclei, "photos": photos, "batches": batch}))
    os.replace(part, target)


@task
async def collect(done: None, prepared: Prepared, table: str) -> Object:
    """One table of every batch's results as an Object. Takes the ``foreach`` result so it runs after every batch."""
    columns: dict[str, list] = {}
    for file in sorted(Path(prepared["results_dir"]).glob("*.json")):
        for column, values in json.loads(file.read_text())[table].items():
            columns.setdefault(column, []).extend(values)
    return await create_object_from_value(columns, name=table, scope="job")


@task
async def measure_speedup(done: None, prepared: Prepared, photos_dir: str) -> Speedup:
    """Time one photo with and without numba. Runs after every batch, so the batches do not slow it down."""
    folder = Path(photos_dir)
    photo = load_photo(folder, photo_names(folder)[0])
    kernel = load_kernel(prepared["kernel_dir"]).grow_nuclei
    find_nuclei(photo, kernel)  # warm the file and memory caches, so neither side pays for them
    started = time.perf_counter()
    python = find_nuclei(photo, kernel.py_func)
    python_done = time.perf_counter()
    numba = find_nuclei(photo, kernel)
    numba_done = time.perf_counter()
    if not np.array_equal(python.labels, numba.labels):
        raise RuntimeError("numba and plain Python found different nuclei")
    return Speedup(
        python_loop=python.loop_seconds,
        numba_loop=numba.loop_seconds,
        python_total=python_done - started,
        numba_total=numba_done - python_done,
    )


@job("numba_nuclei")
def numba_nuclei(batch_size: int = 25):
    """
    Find cell nuclei in the 200 photos of BBBC039, one task per batch.

    Args:
        batch_size: Photos per batch.
    """
    if batch_size < 1:
        raise ValueError(f"batch_size must be at least 1, got {batch_size}")
    photos_dir = fetch_photos()
    prepared = compile_kernel()
    done = foreach(
        process_batch,
        make_batches(photos_dir=photos_dir, batch_size=batch_size),
        partition=1,
        kwargs={"prepared": prepared, "photos_dir": photos_dir},
    )
    return generate_report(
        nuclei=collect(done=done, prepared=prepared, table="nuclei"),
        photos=collect(done=done, prepared=prepared, table="photos"),
        batches=collect(done=done, prepared=prepared, table="batches"),
        speedup=measure_speedup(done=done, prepared=prepared, photos_dir=photos_dir),
        prepared=prepared,
        photos_dir=photos_dir,
    )
