"""EuroSAT land-cover report generation."""

from aaiclick.data.object import Object
from aaiclick.orchestration import task


@task
async def generate_report(dataset: Object, train_sample: Object, infer_sample: Object) -> None:
    """Print the run report as markdown."""
    print("## EuroSAT Land-Cover Classification\n")
    print(f"- Dataset: {await dataset['filename'].count().data():,} tiles")
    print(f"- Training tiles: {await train_sample['filename'].count().data():,}")
    print(f"- Inferred tiles: {await infer_sample['filename'].count().data():,}\n")
    per_class = await train_sample.group_by("label").agg({"filename": "count"})
    print(await per_class.view(order_by="label").markdown())
