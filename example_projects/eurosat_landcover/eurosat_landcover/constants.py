"""Constants for the EuroSAT land-cover example."""

from typing import Literal

Split = Literal["train", "validation", "test"]

# EuroSAT RGB on Hugging Face — the three splits together are the whole dataset (27,000 tiles).
SPLIT_URLS: dict[Split, str] = {
    split: f"https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/{split}/0.parquet"
    for split in ("train", "validation", "test")
}

# Hugging Face redirects twice (resolve URL, then a CDN) before serving the file.
REDIRECTS: dict[str, str | int] = {"max_http_get_redirects": 10}

# Label order as stored in the dataset's Parquet metadata.
CLASS_NAMES = [
    "Annual Crop",
    "Forest",
    "Herbaceous Vegetation",
    "Highway",
    "Industrial Buildings",
    "Pasture",
    "Permanent Crop",
    "Residential Buildings",
    "River",
    "SeaLake",
]

MODEL_FILE = "model.npz"

CLIP_MODEL = "openai/clip-vit-base-patch32"
EMBED_BATCH_SIZE = 128

# Pasture's train-split count — the smallest class, so every class can give exactly n tiles.
MAX_TRAIN_PER_CLASS = 1195
TOTAL_TILES = 27000

# Upper bound on parallel embed tasks; each one loads CLIP (~600 MB) in its own process.
MAX_EMBED_CHUNKS = 32

# A disagreement predicted above this confidence is reported as a possible label error.
CONFIDENT = 0.95

ROLE_TEST = "test"
ROLE_INFER = "infer"
Role = Literal["test", "infer"]
