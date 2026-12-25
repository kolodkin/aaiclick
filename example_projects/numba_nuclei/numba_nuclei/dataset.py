"""BBBC039: microscope photos of cell nuclei with expert outlines (CC0).

https://bbbc.broadinstitute.org/BBBC039 — read straight from the two zip files.
"""

import hashlib
import io
import os
import shutil
import urllib.request
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import ZipFile

import numpy as np
from PIL import Image
from scipy import ndimage

URL = "https://data.broadinstitute.org/bbbc/BBBC039"
SHA256 = {
    "images.zip": "6f30a5d4fe38c928ded972704f085975f8dc0d65d9aa366df00e5a9d449fddd7",
    "masks.zip": "f9e6043d8ca56344a4886f96a700d804d6ee982f31e2b2cd3194af2a053c2710",
}


def _sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def download(folder: Path) -> None:
    """Fetch whichever zip is missing or damaged, renamed into place once verified."""
    for name, expected in SHA256.items():
        target = folder / name
        if target.exists() and _sha256(target) == expected:
            continue
        with NamedTemporaryFile(dir=folder, delete=False) as part:
            try:
                with urllib.request.urlopen(f"{URL}/{name}", timeout=60) as response:
                    shutil.copyfileobj(response, part)
                part.close()
                if _sha256(Path(part.name)) != expected:
                    raise RuntimeError(f"{URL}/{name} does not match its known checksum")
                os.chmod(part.name, 0o644)  # a temporary file is private; other users' tasks share this folder
                os.replace(part.name, target)
            finally:
                Path(part.name).unlink(missing_ok=True)
        print(f"Downloaded {name}")


def photo_names(folder: Path) -> list[str]:
    with ZipFile(folder / "images.zip") as images:
        return sorted(Path(n).stem for n in images.namelist() if n.startswith("images/") and n.endswith(".tif"))


def load_photo(folder: Path, name: str) -> np.ndarray:
    """Brightness above the background, which is the photo's median."""
    with ZipFile(folder / "images.zip") as images:
        photo = np.array(Image.open(io.BytesIO(images.read(f"images/{name}.tif"))), dtype=np.float64)
    return photo - np.median(photo)


def load_outlines(folder: Path, name: str) -> tuple[np.ndarray, int]:
    """The experts' nuclei, numbered from 1, and their count."""
    with ZipFile(folder / "masks.zip") as masks:
        mask = np.array(Image.open(io.BytesIO(masks.read(f"masks/{name}.png"))))[..., 0]
    labels, count = np.zeros(mask.shape, dtype=np.int64), 0
    # Touching nuclei have different values, so each value is numbered on its own.
    for value in np.unique(mask[mask > 0]):
        parts, found = ndimage.label(mask == value)
        labels[parts > 0] = parts[parts > 0] + count
        count += found
    return labels, count
