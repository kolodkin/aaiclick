"""The numba kernel that separates nuclei, and how a task loads it from the shared cache directory."""

import time
from collections.abc import Callable
from typing import NamedTuple

import numba
import numpy as np
from numba.core.dispatcher import Dispatcher
from scipy import ndimage

# Tuned on every fourth photo; the other 150 score about the same.
FLOOR = 0.2  # a nucleus pixel is at least this share of the photo's bright (99th percentile) level
MIN_DEPTH = 0.02  # two peaks are separate nuclei if the dip between them is at least this share of the lower peak
MIN_AREA = 60  # pixels
SMOOTHING = 3.2  # Gaussian sigma, in pixels: removes texture inside a nucleus

_SIGNATURE = "Tuple((int32[:, ::1], int64))(float64[:, ::1], int64[::1], float64, int64)"


def _grow_nuclei(image: np.ndarray, order: np.ndarray, min_depth: float, min_area: int) -> tuple[np.ndarray, int]:
    """Number the nuclei by visiting pixels from brightest to dimmest (``order``).

    A pixel joins the region next to it, or starts one. Where two regions
    meet they merge only if one is still tiny or barely a peak of its own, so
    every decision depends on all the earlier ones: no array operation
    computes this.
    """
    height, width = image.shape
    parent = np.full(height * width, -1, dtype=np.int64)  # union-find; -1: not visited
    area = np.zeros(height * width, dtype=np.int64)
    peak = np.zeros(height * width)
    for pixel in order:
        y = pixel // width
        x = pixel - y * width
        level = image[y, x]
        region = -1
        for dy, dx in ((0, 1), (1, 0), (0, -1), (-1, 0)):
            ny = y + dy
            nx = x + dx
            if not (0 <= ny < height and 0 <= nx < width):
                continue
            other = ny * width + nx
            if parent[other] < 0:
                continue
            while parent[other] != other:
                parent[other] = parent[parent[other]]
                other = parent[other]
            if region < 0:
                region = other
            elif other != region:
                if peak[other] > peak[region]:
                    region, other = other, region
                if area[other] < min_area or peak[other] - level < min_depth * peak[other]:
                    parent[other] = region
                    area[region] += area[other]
        if region < 0:
            region = pixel
            peak[pixel] = level
        parent[pixel] = region
        area[region] += 1

    labels = np.zeros((height, width), dtype=np.int32)
    number = np.zeros(height * width, dtype=np.int32)
    count = 0
    for pixel in order:
        root = pixel
        while parent[root] != root:
            root = parent[root]
        if area[root] < min_area:
            continue
        if number[root] == 0:
            count += 1
            number[root] = count
        labels[pixel // width, pixel % width] = number[root]
    return labels, count


class Kernel(NamedTuple):
    grow_nuclei: Dispatcher
    cache_hit: bool
    seconds: float


def load_kernel(cache_dir: str) -> Kernel:
    """The machine-code kernel: read from ``cache_dir``, or compiled and saved there.

    Numba picks the cache folder when ``njit`` runs, so the folder is set
    first and ``njit`` is called here rather than as a decorator. Numba
    renames cache files into place, so parallel tasks can share the folder.
    """
    numba.config.CACHE_DIR = cache_dir
    started = time.perf_counter()
    kernel = numba.njit(_SIGNATURE, cache=True)(_grow_nuclei)
    return Kernel(kernel, sum(kernel.stats.cache_hits.values()) > 0, time.perf_counter() - started)


class Nuclei(NamedTuple):
    labels: np.ndarray
    count: int
    loop_seconds: float


def find_nuclei(photo: np.ndarray, grow_nuclei: Callable) -> Nuclei:
    """Number the nuclei of a photo: SciPy and NumPy prepare the pixels, ``grow_nuclei`` separates them."""
    smooth = ndimage.gaussian_filter(photo, SMOOTHING)
    lightly = ndimage.gaussian_filter(photo, 0.8)
    bright = np.flatnonzero(lightly >= FLOOR * np.percentile(lightly, 99))
    # A stable sort: equal pixels must be visited in one fixed order.
    order = bright[np.argsort(-smooth.ravel()[bright], kind="stable")]
    started = time.perf_counter()
    labels, count = grow_nuclei(smooth, order, MIN_DEPTH, MIN_AREA)
    return Nuclei(labels, count, time.perf_counter() - started)
