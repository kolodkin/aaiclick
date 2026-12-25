"""Stitch the tiles into a PNG and print the run report."""

from pathlib import Path

import numpy as np
from PIL import Image

from aaiclick import create_object_from_value
from aaiclick.orchestration import task

from .kernel import Prepared, Speedup

IMAGE = Path("tmp/mandelbrot.png")


def _colour(counts: np.ndarray, max_iter: int) -> np.ndarray:
    """RGB image: a colour per escape count, black for points that never diverge."""
    phase = np.log1p(np.arange(max_iter + 1))[:, None] + np.array([3.0, 3.6, 4.2])
    palette = (127.5 * (1 + np.cos(phase))).astype(np.uint8)
    palette[max_iter] = 0
    return palette[counts]


@task
async def generate_report(rendered: None, prepared: Prepared, speedup: Speedup, grid: int, max_iter: int) -> None:
    """Runs after every tile: ``rendered`` is the ``foreach`` result, which is ``None``."""
    stats = {"tile": [], "kernel": [], "load (ms)": [], "render (ms)": []}
    rows = []
    for row in range(grid):
        tiles = []
        for col in range(grid):
            with np.load(Path(prepared["tiles_dir"]) / f"{row}_{col}.npz") as tile:
                tiles.append(tile["counts"])
                stats["tile"].append(f"{row},{col}")
                stats["kernel"].append("cached" if tile["cache_hit"] else "compiled")
                stats["load (ms)"].append(round(float(tile["load_seconds"]) * 1000, 1))
                stats["render (ms)"].append(round(float(tile["render_seconds"]) * 1000, 1))
        rows.append(np.hstack(tiles))
    image = np.vstack(rows)
    IMAGE.parent.mkdir(exist_ok=True)
    Image.fromarray(_colour(image, max_iter)).save(IMAGE)

    tiles, hits = grid * grid, stats["kernel"].count("cached")
    print("## Numba Mandelbrot\n")
    print(f"- **Image**: {image.shape[1]:,} x {image.shape[0]:,} px, saved to `{IMAGE.resolve()}`")
    print(f"- **Tile tasks**: {tiles}, of which {hits} loaded the kernel from the cache")
    print(
        f"- **Kernel prepared**: {'loaded' if prepared['cache_hit'] else 'compiled'} in {prepared['seconds'] * 1000:,.0f} ms"
    )
    if not prepared["cache_hit"]:
        saved = tiles * prepared["seconds"] - sum(stats["load (ms)"]) / 1000
        print(f"- **CPU time saved by the cache**: about {saved:.1f} s of repeated compiling")

    factor = speedup["python_seconds"] / speedup["numba_seconds"]
    render_seconds = sum(stats["render (ms)"]) / 1000
    print("\n### Numba vs plain Python\n")
    print(f"- **Same {speedup['sample_px']} x {speedup['sample_px']} px sample, identical pixels**: ", end="")
    print(f"{speedup['python_seconds']:.2f} s in Python, {speedup['numba_seconds']:.3f} s with numba")
    print(f"- **Speedup**: {factor:.0f}x")
    print(
        f"- **All tiles**: {render_seconds:.1f} s of CPU with numba, about {render_seconds * factor / 60:.0f} min in Python"
    )
    print("\n### Tiles\n")
    print(await (await create_object_from_value(stats)).view(order_by="tile").markdown())
