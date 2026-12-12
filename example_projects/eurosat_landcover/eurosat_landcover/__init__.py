"""
EuroSAT Land-Cover - Satellite Tile Classification Example

Shows where each step of an ML pipeline runs best: ClickHouse does the data
work, Python does the two steps SQL does badly.

- URL Data Loading (create_object_from_url, three Parquet splits, one concat)
- SQL-side Sampling (per-class views + concat; hash-ordered inference sample)
- Parallel Image Embeddings (CLIP ViT-B/32 on CPU in embed_chunks static
  tasks, weights in the global clip cache, PNG bytes read as base64)
- Vector Storage (embeddings as Array(Float32) columns in ClickHouse)
- Training and Inference as separate tasks (scikit-learn logistic regression;
  the model handed over as raw arrays in the job cache)
- SQL-side Evaluation (accuracy, confusion and label-error candidates via
  group_by / join)

Data source: blanchon/EuroSAT_RGB (Hugging Face Parquet) — 27,000 Sentinel-2
tiles, 64x64 RGB, 10 land-cover classes.

Usage (distributed mode — ClickHouse + PostgreSQL, several execution workers):
    ./eurosat_landcover.sh --set embed_chunks=8 --set infer_tiles=all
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
from aaiclick.orchestration import GlobalCache, JobCache, job, task

from .constants import (
    CLASS_NAMES,
    CLIP_MODEL,
    EMBED_BATCH_SIZE,
    MAX_EMBED_CHUNKS,
    MAX_TRAIN_PER_CLASS,
    MODEL_FILE,
    REDIRECTS,
    ROLE_INFER,
    ROLE_TEST,
    SPLIT_URLS,
    TOTAL_TILES,
    Role,
)
from .report import generate_report


def _check_int(name: str, value: object, upper: int) -> None:
    """Raise ``ValueError`` unless ``value`` is an int (not a bool) in ``1..upper``."""
    if isinstance(value, bool) or not isinstance(value, int) or not (1 <= value <= upper):
        raise ValueError(f"{name} must be an integer in 1–{upper:,}, got {value!r}")


def _validate(train_per_class: int, infer_tiles: int | Literal["all"], embed_chunks: int) -> int | None:
    """Check the job params; return the inference row limit (``None`` for ``"all"``)."""
    _check_int("train_per_class", train_per_class, MAX_TRAIN_PER_CLASS)
    _check_int("embed_chunks", embed_chunks, MAX_EMBED_CHUNKS)
    if infer_tiles == "all":
        return None
    # Inference never sees a training tile, so the training sample is off the top.
    untrained = TOTAL_TILES - len(CLASS_NAMES) * train_per_class
    if isinstance(infer_tiles, bool) or not isinstance(infer_tiles, int) or not (1 <= infer_tiles <= untrained):
        raise ValueError(
            f'infer_tiles must be an integer in 1–{untrained:,} (tiles not used for training) or "all", '
            f"got {infer_tiles!r}"
        )
    return infer_tiles


# The sample tables keep these columns only: the PNG bytes stay in ``dataset``.
_ID_COLUMNS = ["filename", "label", "split"]


async def _rows(obj: Object, columns: list[str]) -> dict[str, list]:
    """``obj``'s ``columns`` as column lists, in filename order."""
    return await obj[columns].view(order_by="filename").data(orient=ORIENT_DICT)


def _probabilities(vectors: np.ndarray, coef: np.ndarray, intercept: np.ndarray) -> np.ndarray:
    """Class probabilities of a multinomial logistic regression: softmax of ``vectors · coefᵀ + intercept``."""
    scores = vectors @ coef.T + intercept
    scores -= scores.max(axis=1, keepdims=True)
    exp = np.exp(scores)
    return exp / exp.sum(axis=1, keepdims=True)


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
async def select_infer(dataset: Object, train_sample: Object, infer_tiles: int | None) -> Object:
    """A deterministic sample of the tiles not used for training (all of them when ``None``)."""
    untrained = dataset.with_isin("filename", train_sample["filename"], alias="trained").view(where="trained = 0")
    sample = untrained[_ID_COLUMNS].view(order_by="cityHash64(filename, 1)", limit=infer_tiles)
    return await sample.copy(name="infer_sample", scope="job")


@task
async def needed_tiles(dataset: Object, train_sample: Object, infer_sample: Object) -> Object:
    """Filenames to embed: training sample, test split and inference sample (a tile may repeat)."""
    return await train_sample["filename"].concat(
        dataset.view(where="split = 'test'")["filename"], infer_sample["filename"], name="needed", scope="job"
    )


@task
async def embed_part(
    dataset: Object, needed: Object, chunk: int, chunks: int, cache: GlobalCache = GlobalCache("clip")
) -> Object:
    """CLIP vectors for this chunk's share of the needed tiles, each tile embedded once.

    A tile belongs to chunk ``cityHash64(filename, 2) % chunks``, so the chunks
    are disjoint and together cover every needed tile. The tiles are read
    straight from ``dataset`` with a filename ``IN`` filter, so the PNG bytes
    are never copied. This is the one step where pixels leave ClickHouse: PNG
    bytes come out base64-encoded (the Object API returns String columns as
    text, so raw binary would not decode), Pillow decodes them, and CLIP runs
    on CPU in batches. The weights live in the global ``clip`` cache, so later
    chunks, runs and jobs skip the download.
    """
    tiles = (
        dataset.with_isin("filename", needed, alias="needed")
        .view(where=f"needed = 1 AND cityHash64(filename, 2) % {chunks} = {chunk}", order_by="filename")
        .with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})
    )
    # The chunk is the memory bound: raise embed_chunks to hold fewer images at once.
    rows = await tiles[["filename", "split", "label", "png_b64"]].data(orient=ORIENT_DICT)

    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path).eval()
    processor = CLIPProcessor.from_pretrained(CLIP_MODEL, cache_dir=cache.path)
    started = time.perf_counter()
    images = [Image.open(io.BytesIO(base64.b64decode(b))).convert("RGB") for b in rows.pop("png_b64")]
    rows["embedding"] = [
        vec
        for i in range(0, len(images), EMBED_BATCH_SIZE)
        for vec in _image_vectors(model, processor, images[i : i + EMBED_BATCH_SIZE]).tolist()
    ]
    print(f"Embedded {len(images):,} tiles in {time.perf_counter() - started:.0f}s (chunk {chunk + 1}/{chunks})")
    return await create_object_from_value(rows, fields={"embedding": FieldSpec(type="Float32")})


@task
async def collect_vectors(parts: list[Object]) -> Object:
    """All chunks' vectors in one ``vectors`` Object."""
    if len(parts) == 1:
        return await parts[0].copy(name="vectors", scope="job")
    return await parts[0].concat(*parts[1:], name="vectors", scope="job")


@task
async def train(vectors: Object, train_sample: Object, cache: JobCache = JobCache("model")) -> str:
    """Fit logistic regression on the training vectors; save it to the job cache.

    The classifier is the second step SQL does badly: 5,130 weights fitted in
    seconds. It is saved as raw arrays (``classes``, ``coef``, ``intercept``),
    not a pickle: every task of the deployment can write the cache, so
    ``predict`` loads nothing that could run code. Returns the file name, so
    ``predict`` waits for it.
    """
    trained = vectors.with_isin("filename", train_sample["filename"], alias="trained").view(where="trained = 1")
    rows = await _rows(trained, ["label", "embedding"])
    x, y = np.array(rows["embedding"], dtype=np.float32), np.array(rows["label"])
    classifier = LogisticRegression(max_iter=3000, C=10).fit(x, y)
    # The saved arrays alone must give the estimator's own probabilities.
    assert np.allclose(
        _probabilities(x, classifier.coef_, classifier.intercept_), classifier.predict_proba(x), atol=1e-6
    )

    partial = cache.path / f"{MODEL_FILE}.partial.npz"
    np.savez(partial, classes=classifier.classes_, coef=classifier.coef_, intercept=classifier.intercept_)
    partial.rename(cache.path / MODEL_FILE)
    return MODEL_FILE


@task
async def predict(
    vectors: Object, infer_sample: Object, model_file: str, cache: JobCache = JobCache("model")
) -> Object:
    """Score the test split and the inference sample with the saved model.

    One row per tile and role: a test tile that is also in the inference
    sample gets a row for each.
    """
    path = cache.path / model_file
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found: train wrote it on another worker host, or the job cache is gone. "
            "Workers on several hosts need AAICLICK_CACHE_DIR on a shared folder; re-run the job."
        )
    with np.load(path, allow_pickle=False) as saved:
        classes, coef, intercept = saved["classes"], saved["coef"], saved["intercept"]

    inferred = vectors.with_isin("filename", infer_sample["filename"], alias="inferred")
    roles: dict[Role, Object] = {
        ROLE_TEST: vectors.view(where="split = 'test'"),
        ROLE_INFER: inferred.view(where="inferred = 1"),
    }
    out: dict[str, list] = {"filename": [], "role": [], "label": [], "predicted": [], "confidence": []}
    for role, tiles in roles.items():
        rows = await _rows(tiles, ["filename", "label", "embedding"])
        proba = _probabilities(np.array(rows["embedding"], dtype=np.float32), coef, intercept)
        out["filename"].extend(rows["filename"])
        out["role"].extend([role] * len(rows["filename"]))
        out["label"].extend(rows["label"])
        out["predicted"].extend(classes[proba.argmax(1)].tolist())
        out["confidence"].extend(proba.max(1).round(4).tolist())
    return await create_object_from_value(out, name="predictions", scope="job")


# =============================================================================
# Job Definition
# =============================================================================


@job("eurosat_landcover")
def eurosat_landcover_pipeline(
    train_per_class: int = 100,
    infer_tiles: int | Literal["all"] = 5000,
    embed_chunks: int = 4,
):
    """
    EuroSAT Land-Cover Pipeline.

    Trains logistic regression on CLIP vectors of ``train_per_class`` tiles per
    class, measures accuracy on the official test split, and infers labels for
    ``infer_tiles`` tiles the model was not trained on (``"all"`` for every
    one). CLIP embedding, the slow step, runs as ``embed_chunks`` parallel tasks.

    Params are checked here, when the job is created, so a bad value fails in
    seconds rather than after the downloads.

    Args:
        train_per_class: Training tiles per class from the train split (1–1,195).
        infer_tiles: Tiles to infer labels for (1 to 27,000 minus the training
            tiles), or ``"all"``.
        embed_chunks: Parallel embed tasks (1–32).
    """
    infer_limit = _validate(train_per_class, infer_tiles, embed_chunks)
    dataset = load_dataset()
    train_sample = select_train(dataset=dataset, train_per_class=train_per_class)
    infer_sample = select_infer(dataset=dataset, train_sample=train_sample, infer_tiles=infer_limit)
    needed = needed_tiles(dataset=dataset, train_sample=train_sample, infer_sample=infer_sample)
    parts = [embed_part(dataset=dataset, needed=needed, chunk=i, chunks=embed_chunks) for i in range(embed_chunks)]
    vectors = collect_vectors(parts=parts)
    model_file = train(vectors=vectors, train_sample=train_sample)
    predictions = predict(vectors=vectors, infer_sample=infer_sample, model_file=model_file)
    return generate_report(
        train_sample=train_sample,
        vectors=vectors,
        predictions=predictions,
        train_per_class=train_per_class,
        embed_chunks=embed_chunks,
    )
