"""EuroSAT land-cover report generation."""

from aaiclick.data.models import Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import task


@task
async def generate_report(train_sample: Object, vectors: Object, predictions: Object) -> None:
    """Print the run report as markdown."""
    print("## EuroSAT Land-Cover Classification\n")
    print(f"- Training tiles: {await train_sample['filename'].count().data():,}")
    print(f"- Embedded tiles: {await vectors['filename'].count().data():,}")
    test = predictions.view(where="role = 'test'")
    infer = predictions.view(where="role = 'infer'")
    print(f"- Test predictions: {await test['filename'].count().data():,}")
    print(f"- Infer predictions: {await infer['filename'].count().data():,}")
    correct = test.with_columns({"correct": Computed("UInt8", "predicted = label")})
    print(f"- Test accuracy: {await correct['correct'].mean().data():.1%}")
