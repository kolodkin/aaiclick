"""Print the run report and save a picture of one photo with its nuclei coloured in.

Every count, mean and ranking runs in ClickHouse; Python only formats the markdown.
"""

from pathlib import Path

import numpy as np
from PIL import Image

from aaiclick.data.models import Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import task

from .dataset import load_photo
from .kernel import find_nuclei, load_kernel
from .models import Prepared, Speedup

PICTURE = Path("tmp/nuclei.png")


def _save_picture(photo: np.ndarray, labels: np.ndarray) -> None:
    """The photo, and next to it the same photo with a colour per nucleus."""
    grey = np.clip(photo / np.percentile(photo, 99.8), 0, 1)[..., None] ** 0.6
    colours = np.random.default_rng(3).uniform(0.3, 1, (labels.max() + 1, 3))
    colours[0] = 1  # background keeps its grey
    picture = np.hstack([np.repeat(grey, 3, axis=2), colours[labels] * grey])
    PICTURE.parent.mkdir(exist_ok=True)
    Image.fromarray((picture * 255).astype(np.uint8)).save(PICTURE)


async def _accuracy_section(photos: Object) -> None:
    [experts] = await photos["experts"].sum().data()
    [found] = await photos["found"].sum().data()
    [matched] = await photos["matched"].sum().data()
    print("### Accuracy\n")
    print(f"- **Nuclei found**: {found:,}; outlined by experts: {experts:,}; matched: {matched:,}")
    print(f"- **Precision**: {matched / found:.1%} of the found nuclei are real")
    print(f"- **Recall**: {matched / experts:.1%} of the experts' nuclei were found")
    print(f"- **F1**: {2 * matched / (found + experts):.2f}\n")
    print("#### Photos with the most missed nuclei\n")
    missed = photos.with_columns({"missed": Computed("Int64", "experts - matched")})
    print(await missed.view(order_by="missed DESC, photo", limit=5).markdown(truncate={"photo": 24}))


async def _nuclei_section(nuclei: Object) -> None:
    print("\n### Measured nuclei\n")
    [area] = await nuclei["area"].quantile(0.5).data()
    [brightness] = await nuclei["brightness"].quantile(0.5).data()
    print(f"- **Median area**: {area:,.0f} px")
    print(f"- **Median brightness above background**: {brightness:,.0f}")


async def _speed_section(batches: Object, prepared: Prepared, speedup: Speedup) -> None:
    print("\n### Numba vs plain Python (one photo, identical result)\n")
    for name, python, numba in (
        ("Pixel loop", speedup.python_loop, speedup.numba_loop),
        ("Whole detection, with the SciPy and NumPy steps", speedup.python_total, speedup.numba_total),
    ):
        print(
            f"- **{name}**: {python * 1000:,.0f} ms in Python, {numba * 1000:,.1f} ms with numba ({python / numba:.0f}x)"
        )

    [tasks] = await batches["batch"].count().data()
    [cached] = await batches.view(where="kernel = 'cached'").count().data()
    print("\n### Kernel cache\n")
    print(f"- **Prepared**: {'loaded' if prepared.cache_hit else 'compiled'} in {prepared.seconds * 1000:,.0f} ms")
    print(f"- **Batch tasks**: {tasks}, of which {cached} loaded the kernel from the cache\n")
    print(await batches.view(order_by="batch").markdown())


@task
async def generate_report(
    nuclei: Object, photos: Object, batches: Object, speedup: Speedup, prepared: Prepared, photos_dir: str
) -> None:
    """Print the run report as markdown."""
    # The most crowded photo: it shows best how touching nuclei are separated.
    crowded = (await photos.view(order_by="experts DESC, photo", limit=1)["photo"].data())[0]
    photo = load_photo(Path(photos_dir), crowded)
    _save_picture(photo, find_nuclei(photo, load_kernel(prepared.kernel_dir).grow_nuclei).labels)

    [n_photos] = await photos["photo"].count().data()
    print("## Numba Nuclei\n")
    print(f"- **Photos**: {n_photos}")
    print(f"- **Picture**: photo `{crowded}` with its nuclei coloured in, saved to `{PICTURE.resolve()}`\n")
    await _accuracy_section(photos)
    await _nuclei_section(nuclei)
    await _speed_section(batches, prepared, speedup)
