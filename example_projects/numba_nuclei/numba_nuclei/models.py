"""What tasks hand to each other."""

from pydantic import BaseModel


class Prepared(BaseModel):
    """The compiled kernel's folder and the folder for the batches' results."""

    kernel_dir: str
    results_dir: str
    cache_hit: bool
    seconds: float


class Speedup(BaseModel):
    """One photo's pixel loop, and its whole detection, in plain Python and with numba."""

    python_loop: float
    numba_loop: float
    python_total: float
    numba_total: float
