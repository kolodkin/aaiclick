"""What tasks hand to each other.

Dicts, not Pydantic models: ``foreach`` kwargs are stored as JSON again for
each partition task, which a model instance does not survive.
"""

from typing import TypedDict


class Prepared(TypedDict):
    """The compiled kernel's folder and the folder for the batches' results."""

    kernel_dir: str
    results_dir: str
    cache_hit: bool
    seconds: float


class Speedup(TypedDict):
    """One photo's pixel loop, and its whole detection, in plain Python and with numba."""

    python_loop: float
    numba_loop: float
    python_total: float
    numba_total: float
