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

import base64
import io
import time
from typing import Literal

import numpy as np
import torch
from PIL import Image
from sklearn.linear_model import LogisticRegression
from transformers import CLIPModel, CLIPProcessor

from aaiclick import ORIENT_DICT, create_object_from_url, create_object_from_value
from aaiclick.data.models import Computed, FieldSpec
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, job, task

from .constants import (
    CLIP_MODEL,
    EMBED_BATCH_SIZE,
    MAX_TRAIN_PER_CLASS,
    REDIRECTS,
    ROLE_INFER,
    ROLE_TEST,
    SPLIT_URLS,
    TOTAL_TILES,
    Role,
)
from .report import generate_report


def _validate(train_per_class: int, infer_tiles: int | Literal["all"]) -> int | None:
    """Check the job params; return the inference row limit (``None`` for ``"all"``)."""
    if (
        isinstance(train_per_class, bool)
        or not isinstance(train_per_class, int)
        or not (1 <= train_per_class <= MAX_TRAIN_PER_CLASS)
    ):
        raise ValueError(f"train_per_class must be an integer in 1–{MAX_TRAIN_PER_CLASS:,}, got {train_per_class!r}")
    if infer_tiles == "all":
        return None
    if isinstance(infer_tiles, bool) or not isinstance(infer_tiles, int) or not (1 <= infer_tiles <= TOTAL_TILES):
        raise ValueError(f'infer_tiles must be an integer in 1–{TOTAL_TILES:,} or "all", got {infer_tiles!r}')
    return infer_tiles


# The sample tables keep these columns only: the PNG bytes stay in ``dataset``.
_ID_COLUMNS = ["filename", "label", "split"]

# Rows pulled into Python per page — bounds image memory (the vectors are still held whole).
_PAGE_ROWS = 2048


async def _pages(obj: Object, columns: list[str]):
    """Yield ``obj`` as column dicts of at most ``_PAGE_ROWS`` rows, in filename order."""
    total = await obj["filename"].count().data()
    for offset in range(0, total, _PAGE_ROWS):
        page = await obj[columns].view(order_by="filename", limit=_PAGE_ROWS, offset=offset).data(orient=ORIENT_DICT)
        # A single selected column comes back as a plain list.
        yield page if isinstance(page, dict) else {columns[0]: page}


async def _filenames(obj: Object) -> list[str]:
    """Every filename in ``obj``, in filename order."""
    names: list[str] = []
    async for page in _pages(obj, ["filename"]):
        names.extend(page["filename"])
    return names


def _image_vectors(model: CLIPModel, processor: CLIPProcessor, images: list[Image.Image]) -> np.ndarray:
    """L2-normalized CLIP image vectors, one row per image."""
    with torch.no_grad():
        out = model.get_image_features(**processor(images=images, return_tensors="pt"))
    # Newer transformers wrap the projected embedding in an output object.
    feats = out if isinstance(out, torch.Tensor) else out.pooler_output
    return torch.nn.functional.normalize(feats, dim=-1).numpy()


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
    """Exactly ``train_per_class`` train-split tiles per class, in one pass (``LIMIT n BY label``).

    Hash order makes the pick deterministic yet spread across each class.
    """
    sample = dataset[_ID_COLUMNS].view(
        where="split = 'train'", order_by="cityHash64(filename)", limit=(train_per_class, "label")
    )
    return await sample.copy(name="train_sample", scope="job")


@task
async def select_infer(dataset: Object, infer_tiles: int | None) -> Object:
    """A deterministic sample of the whole dataset to infer labels for (every tile when ``None``)."""
    sample = dataset[_ID_COLUMNS].view(order_by="cityHash64(filename, 1)", limit=infer_tiles)
    return await sample.copy(name="infer_sample", scope="job")


@task
async def embed(
    dataset: Object, train_sample: Object, infer_sample: Object, cache: GlobalCache = GlobalCache("clip")
) -> Object:
    """CLIP vectors for every tile the run needs, each tile embedded once.

    The needed tiles — training sample, test split and inference sample — are
    read straight from ``dataset`` with a filename ``IN`` filter, so the PNG
    bytes are never copied and each tile comes out once. This is the one step
    where pixels leave ClickHouse: PNG bytes come out base64-encoded (the
    Object API returns String columns as text, so raw binary would not decode),
    Pillow decodes them, and CLIP runs on CPU in batches. The weights live in
    the global ``clip`` cache, so later runs and jobs skip the download.
    """
    needed = await train_sample["filename"].concat(
        dataset.view(where="split = 'test'")["filename"], infer_sample["filename"]
    )
    unique = (
        dataset.with_isin("filename", needed, alias="needed")
        .view(where="needed = 1")
        .with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})
    )

    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path).eval()
    processor = CLIPProcessor.from_pretrained(CLIP_MODEL, cache_dir=cache.path)
    columns: dict[str, list] = {"filename": [], "split": [], "label": [], "embedding": []}
    started = time.perf_counter()
    async for page in _pages(unique, ["filename", "split", "label", "png_b64"]):
        images = [Image.open(io.BytesIO(base64.b64decode(b))).convert("RGB") for b in page["png_b64"]]
        for i in range(0, len(images), EMBED_BATCH_SIZE):
            columns["embedding"].extend(_image_vectors(model, processor, images[i : i + EMBED_BATCH_SIZE]).tolist())
        for col in ("filename", "split", "label"):
            columns[col].extend(page[col])
    print(f"Embedded {len(columns['filename']):,} tiles in {time.perf_counter() - started:.0f}s ({CLIP_MODEL})")

    return await create_object_from_value(
        columns, name="vectors", scope="job", fields={"embedding": FieldSpec(type="Float32")}
    )


@task
async def train_and_predict(vectors: Object, train_sample: Object, infer_sample: Object) -> Object:
    """Fit logistic regression on the training vectors; predict the test split and the inference sample.

    The classifier is the second step SQL does badly: 5,130 weights fitted in
    seconds. It never leaves this task — only its predictions are written
    back, one row per tile and role (a test tile that is also in the
    inference sample gets a row for each).
    """
    by_name: dict[str, tuple[str, int, list[float]]] = {}
    async for page in _pages(vectors, ["filename", "split", "label", "embedding"]):
        for name, split, label, vec in zip(
            page["filename"], page["split"], page["label"], page["embedding"], strict=True
        ):
            by_name[name] = (split, label, vec)

    train_names = await _filenames(train_sample)
    classifier = LogisticRegression(max_iter=3000, C=10).fit(
        np.array([by_name[n][2] for n in train_names]), np.array([by_name[n][1] for n in train_names])
    )

    roles: dict[Role, list[str]] = {
        ROLE_TEST: [n for n, (split, _, _) in by_name.items() if split == "test"],
        ROLE_INFER: await _filenames(infer_sample),
    }
    rows: dict[str, list] = {"filename": [], "role": [], "label": [], "predicted": [], "confidence": []}
    for role, names in roles.items():
        proba = classifier.predict_proba(np.array([by_name[n][2] for n in names]))
        rows["filename"].extend(names)
        rows["role"].extend([role] * len(names))
        rows["label"].extend(by_name[n][1] for n in names)
        rows["predicted"].extend(classifier.classes_[proba.argmax(1)].tolist())
        rows["confidence"].extend(proba.max(1).round(4).tolist())
    return await create_object_from_value(rows, name="predictions", scope="job")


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
    vectors = embed(dataset=dataset, train_sample=train_sample, infer_sample=infer_sample)
    predictions = train_and_predict(vectors=vectors, train_sample=train_sample, infer_sample=infer_sample)
    return generate_report(
        train_sample=train_sample, vectors=vectors, predictions=predictions, train_per_class=train_per_class
    )
