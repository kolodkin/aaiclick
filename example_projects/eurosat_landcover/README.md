EuroSAT Land-Cover Classification
---

Satellite land-cover classification on [EuroSAT](https://huggingface.co/datasets/blanchon/EuroSAT_RGB) — 27,000 Sentinel-2 tiles (64×64 RGB) in 10 classes, loaded from Hugging Face Parquet straight into ClickHouse. Each step runs where it is cheapest: ClickHouse loads all three splits, samples `train_per_class` training tiles per class and the inference set, stores CLIP ViT-B/32 image vectors as `Array(Float32)` columns, and computes every accuracy, confusion and label-error figure; Python embeds the images on CPU in `embed_chunks` parallel tasks, `train` fits a scikit-learn logistic regression and stores it as a 10-row `model` Object that `predict` reads. The two hand-offs use different storage on purpose: the trained model is 10 rows of 512 weights that belong to this run, so it is a job-scoped ClickHouse Object that any worker can read and that is dropped with the job; the ~600 MB of CLIP weights never change, so they live in the global `clip` cache directory, downloaded once per machine and reused by every chunk and every later job. The report gives accuracy plus per-class precision and recall on the official test split, then compares predictions with the dataset's labels across `infer_tiles` tiles the model was not trained on (`all` for every one) — confident disagreements are listed as possible label errors. Runs in distributed mode: ClickHouse + PostgreSQL servers named by `AAICLICK_CH_URL` / `AAICLICK_SQL_URL`, with `WORKERS` execution workers (default 4); the first run downloads the CLIP weights and ~175 MB of Parquet.

```bash
AAICLICK_CH_URL=clickhouse://... AAICLICK_SQL_URL=postgresql+asyncpg://... ./eurosat_landcover.sh

# More training tiles, infer labels for every untrained tile, 8 chunks on 8 workers
WORKERS=8 ./eurosat_landcover.sh --set train_per_class=400 --set infer_tiles=all --set embed_chunks=8
```

See SPEC.md for design notes.
