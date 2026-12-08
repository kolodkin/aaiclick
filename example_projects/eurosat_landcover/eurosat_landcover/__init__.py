"""
EuroSAT Land-Cover - Satellite Tile Classification Example

Shows where each step of an ML pipeline runs best: ClickHouse does the data
work, Python does the two steps SQL does badly.

- URL Data Loading (create_object_from_url, three Parquet splits, one concat)
- SQL-side Sampling (per-class views + concat; hash-ordered inference sample)
- Local Image Embeddings (CLIP ViT-B/32 on CPU, PNG bytes read as base64)
- Vector Storage (embeddings as Array(Float32) columns in ClickHouse)
- Classification (scikit-learn logistic regression on the stored vectors)
- SQL-side Evaluation (accuracy, confusion and label-error candidates via
  group_by / join)

Data source: blanchon/EuroSAT_RGB (Hugging Face Parquet) — 27,000 Sentinel-2
tiles, 64x64 RGB, 10 land-cover classes.

Usage (local mode — the whole DAG in-process on embedded chdb + SQLite):
    python -m eurosat_landcover --params '{"train_per_class": 400, "infer_tiles": "all"}'
"""

from typing import Literal

from aaiclick import create_object_from_url
from aaiclick.data.models import Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import job, task

from .constants import MAX_TRAIN_PER_CLASS, REDIRECTS, SPLIT_URLS, TOTAL_TILES
from .report import generate_report


def _validate(train_per_class: int, infer_tiles: int | Literal["all"]) -> int | None:
    """Check the job params; return the inference row limit (``None`` for ``"all"``)."""
    if isinstance(train_per_class, bool) or not isinstance(train_per_class, int) or not (
        1 <= train_per_class <= MAX_TRAIN_PER_CLASS
    ):
        raise ValueError(f"train_per_class must be an integer in 1–{MAX_TRAIN_PER_CLASS:,}, got {train_per_class!r}")
    if infer_tiles == "all":
        return None
    if isinstance(infer_tiles, bool) or not isinstance(infer_tiles, int) or not (1 <= infer_tiles <= TOTAL_TILES):
        raise ValueError(f'infer_tiles must be an integer in 1–{TOTAL_TILES:,} or "all", got {infer_tiles!r}')
    return infer_tiles


# =============================================================================
# Tasks
# =============================================================================


@task
async def load_dataset() -> Object:
    """Load all three splits straight from Hugging Face into one ``dataset`` Object.

    ClickHouse's ``url()`` reads each Parquet file; the image struct comes along
    untouched (PNG bytes stay in ClickHouse until the embed step). A literal
    ``split`` column records where each tile came from.
    """
    parts = []
    for split, url in SPLIT_URLS.items():
        loaded = await create_object_from_url(
            url=url,
            columns=["image", "label", "filename"],
            format="Parquet",
            ch_settings=REDIRECTS,
        )
        parts.append(loaded.with_columns({"split": Computed("String", f"'{split}'")}))
    return await parts[0].concat(*parts[1:], name="dataset", scope="job")


@task
async def select_train(dataset: Object, train_per_class: int) -> Object:
    """Exactly ``train_per_class`` train-split tiles per class: one view per label, one concat.

    Hash order makes the pick deterministic yet spread across each class.
    """
    views = [
        dataset.view(where=f"split = 'train' AND label = {c}", order_by="cityHash64(filename)", limit=train_per_class)
        for c in range(10)
    ]
    return await views[0].concat(*views[1:], name="train_sample", scope="job")


@task
async def select_infer(dataset: Object, infer_tiles: int | None) -> Object:
    """A deterministic sample of the whole dataset to infer labels for (every tile when ``None``)."""
    sample = dataset.view(order_by="cityHash64(filename, 1)", limit=infer_tiles)
    return await sample.copy(name="infer_sample", scope="job")


# =============================================================================
# Job Definition
# =============================================================================


@job("eurosat_landcover")
def eurosat_landcover_pipeline(
    train_per_class: int = 100,
    infer_tiles: int | Literal["all"] = 5000,
):
    """
    EuroSAT Land-Cover Pipeline.

    Trains logistic regression on CLIP vectors of ``train_per_class`` tiles per
    class, measures accuracy on the official test split, and infers labels for
    ``infer_tiles`` tiles of the whole dataset (``"all"`` for every tile).

    Params are checked here, when the job is created, so a bad value fails in
    seconds rather than after the downloads.

    Args:
        train_per_class: Training tiles per class from the train split (1–1,195).
        infer_tiles: Tiles to infer labels for (1–27,000), or ``"all"``.
    """
    infer_limit = _validate(train_per_class, infer_tiles)
    dataset = load_dataset()
    train_sample = select_train(dataset=dataset, train_per_class=train_per_class)
    infer_sample = select_infer(dataset=dataset, infer_tiles=infer_limit)
    return generate_report(dataset=dataset, train_sample=train_sample, infer_sample=infer_sample)
