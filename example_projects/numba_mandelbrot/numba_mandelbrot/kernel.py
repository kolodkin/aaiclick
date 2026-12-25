"""The numba kernel and how a task loads it from the shared cache directory."""

import time
from typing import NamedTuple, TypedDict

import numba
import numpy as np
from numba.core.dispatcher import Dispatcher

_SIGNATURE = "uint16[:, ::1](float64, float64, float64, int64, int64)"


def _escape_counts(x0: float, y0: float, step: float, size: int, max_iter: int) -> np.ndarray:
    """Iterations before each pixel of a ``size`` x ``size`` tile diverges (``max_iter``: never)."""
    counts = np.empty((size, size), dtype=np.uint16)
    for row in range(size):
        ci = y0 + row * step
        for col in range(size):
            cr = x0 + col * step
            zr = zi = 0.0
            n = 0
            while n < max_iter and zr * zr + zi * zi <= 4.0:
                zr, zi = zr * zr - zi * zi + cr, 2.0 * zr * zi + ci
                n += 1
            counts[row, col] = n
    return counts


class Prepared(TypedDict):
    """What ``compile_kernel`` hands to the tile tasks and the report.

    A dict, not a Pydantic model: ``foreach`` kwargs are stored as JSON again
    for each partition task, which a model instance does not survive.
    """

    kernel_dir: str
    tiles_dir: str
    cache_hit: bool
    seconds: float


class Speedup(TypedDict):
    """The same pixels computed by plain Python and by the compiled kernel."""

    sample_px: int
    python_seconds: float
    numba_seconds: float


class Kernel(NamedTuple):
    escape_counts: Dispatcher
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
    kernel = numba.njit(_SIGNATURE, cache=True)(_escape_counts)
    return Kernel(kernel, sum(kernel.stats.cache_hits.values()) > 0, time.perf_counter() - started)
