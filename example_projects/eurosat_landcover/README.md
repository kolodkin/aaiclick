EuroSAT Land-Cover Classification
---

Satellite land-cover classification on [EuroSAT](https://huggingface.co/datasets/blanchon/EuroSAT_RGB) — 27,000 Sentinel-2 tiles (64×64 RGB) in 10 classes, loaded from Hugging Face Parquet straight into ClickHouse. Each step runs where it is cheapest: ClickHouse loads all three splits, samples `train_per_class` training tiles per class and the inference set, stores CLIP ViT-B/32 image vectors as `Array(Float32)` columns, and computes every accuracy, confusion and label-error figure; Python only embeds the images on CPU and fits a scikit-learn logistic regression on the stored vectors. The report gives accuracy plus per-class precision and recall on the official test split, then compares predictions with the dataset's labels across `infer_tiles` tiles (`"all"` for the whole dataset) — confident disagreements are listed as possible label errors. Runs in local mode: the whole job in one process on embedded chdb + SQLite, no servers; the first run downloads ~600 MB of CLIP weights, kept in `~/.aaiclick/cache/global/clip` for later runs, and ~175 MB of Parquet.

```bash
./eurosat_landcover.sh

# More training tiles, infer labels for the whole dataset (~15 min on 4 CPU cores)
./eurosat_landcover.sh --params '{"train_per_class": 400, "infer_tiles": "all"}'
```

See SPEC.md for design notes.
