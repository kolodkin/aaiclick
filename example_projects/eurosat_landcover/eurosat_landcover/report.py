"""EuroSAT land-cover report generation.

Every count, mean and grouping runs in ClickHouse; Python only picks each
class's most frequent wrong prediction from the small confusion table and
formats the markdown.
"""

from aaiclick import ORIENT_DICT, create_object_from_value
from aaiclick.data.models import Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import task

from .constants import CLASS_NAMES, CLIP_MODEL, CONFIDENT, ROLE_INFER, ROLE_TEST


async def _count(obj: Object) -> int:
    return await obj["filename"].count().data()


async def _class_names(key: str, column: str) -> Object:
    """A ten-row lookup Object: ``key`` (label id) → ``column`` (class name)."""
    return await create_object_from_value({key: list(range(len(CLASS_NAMES))), column: CLASS_NAMES})


async def _most_mistaken_for(test: Object) -> dict[int, str]:
    """Per true label, the class it is most often predicted as, with the count (``-`` if never wrong)."""
    pairs = await test.view(where="predicted != label").group_by("label", "predicted").agg({"filename": "count"})
    rows = await pairs.data(orient=ORIENT_DICT)
    best: dict[int, tuple[int, int]] = {}
    for label, predicted, count in zip(rows["label"], rows["predicted"], rows["filename"], strict=True):
        # Highest count wins; ties go to the lower class id so the report is stable.
        if label not in best or (count, -predicted) > (best[label][1], -best[label][0]):
            best[label] = (predicted, count)
    return {
        label: f"{CLASS_NAMES[best[label][0]]} ({best[label][1]})" if label in best else "-"
        for label in range(len(CLASS_NAMES))
    }


async def _test_section(test: Object) -> None:
    correct = test.with_columns({"correct": Computed("UInt8", "predicted = label")})
    hits, total = await correct["correct"].sum().data(), await _count(test)

    # Recall: share of a class's tiles predicted right. Precision: share of a class's predictions that are right.
    by_class = await correct.group_by("label").agg({"filename": "count", "correct": "mean"})
    precision = (
        await (await correct.group_by("predicted").agg({"correct": "mean"}))
        .rename({"predicted": "label", "correct": "class_precision"})
        .copy()
    )
    mistaken = await _most_mistaken_for(test)
    mistaken_obj = await create_object_from_value({"label": list(mistaken), "mistaken_for": list(mistaken.values())})
    table = await (await by_class.join(await _class_names("label", "class"), on="label")).join(mistaken_obj, on="label")
    # Left join: a class never predicted has no precision row and counts as 0.
    table = await table.join(precision, on="label", how="left")
    p = "ifNull(class_precision, 0)"
    table = table.with_columns(
        {
            "p": Computed("Float64", p),
            # F1: harmonic mean of precision and recall, 0 when both are 0.
            "f1_value": Computed("Float64", f"if({p} + correct = 0, 0, 2 * {p} * correct / ({p} + correct))"),
        }
    )

    print("### Test accuracy\n")
    print(f"- **Accuracy**: {hits / total:.1%} ({hits:,} / {total:,})")
    print(f"- **Macro precision**: {await table['p'].mean().data():.1%}")
    print(f"- **Macro recall**: {await table['correct'].mean().data():.1%}")
    print(f"- **Macro F1**: {await table['f1_value'].mean().data():.1%}\n")

    shaped = table.with_columns(
        {
            "precision": Computed("String", "printf('%.1f%%', p * 100)"),
            "recall": Computed("String", "printf('%.1f%%', correct * 100)"),
            "f1": Computed("String", "printf('%.1f%%', f1_value * 100)"),
        }
    )
    print(
        await shaped[["label", "class", "filename", "precision", "recall", "f1", "mistaken_for"]]
        .rename({"filename": "tiles", "mistaken_for": "most often mistaken for"})
        .view(order_by="label")
        .markdown()
    )


async def _print_top_pairs(wrong: Object) -> None:
    """The five most frequent (labelled as → predicted as) disagreements."""
    pairs = await wrong.group_by("label", "predicted").agg({"filename": "count"})
    pairs = await (await pairs.join(await _class_names("label", "labelled_as"), on="label")).join(
        await _class_names("predicted", "predicted_as"), on="predicted"
    )
    print(
        await pairs[["labelled_as", "predicted_as", "filename"]]
        .rename({"labelled_as": "labelled as", "predicted_as": "predicted as", "filename": "tiles"})
        .view(order_by="tiles DESC, `labelled as`, `predicted as`", limit=5)
        .markdown()
    )


async def _inference_section(infer: Object) -> None:
    total = await _count(infer)
    wrong = infer.view(where="predicted != label")
    disagreements = await _count(wrong)
    confident = infer.view(where=f"predicted != label AND confidence > {CONFIDENT}")
    n_confident = await _count(confident)
    print(f"\n### Inference ({total:,} tiles)\n")
    print(f"- Agreement with dataset label: {(total - disagreements) / total:.1%}")
    print(f"- Disagreements: {disagreements:,}")
    print(f"- Confident disagreements (> {CONFIDENT}): {n_confident:,}\n")

    labelled = (
        await (await infer.group_by("label").agg({"filename": "count"})).rename({"filename": "n_labelled"}).copy()
    )
    predicted = (
        await (await infer.group_by("predicted").agg({"filename": "count"}))
        .rename({"predicted": "label", "filename": "n_predicted"})
        .copy()
    )
    # Start from all ten classes: a class absent from either side counts 0, not NULL.
    counts = await (await (await _class_names("label", "class")).join(labelled, on="label", how="left")).join(
        predicted, on="label", how="left"
    )
    n_labelled, n_predicted = "toInt64(ifNull(n_labelled, 0))", "toInt64(ifNull(n_predicted, 0))"
    shaped = counts.with_columns(
        {
            "labelled": Computed("Int64", n_labelled),
            "predicted": Computed("Int64", n_predicted),
            "difference": Computed(
                "String", f"concat(if({n_predicted} > {n_labelled}, '+', ''), toString({n_predicted} - {n_labelled}))"
            ),
        }
    )
    print(await shaped[["label", "class", "labelled", "predicted", "difference"]].view(order_by="label").markdown())

    print("\n#### Top confused pairs\n")
    if disagreements == 0:
        print("- None.")
    else:
        await _print_top_pairs(wrong)

    print("\n#### Possible label errors\n")
    if n_confident == 0:
        print(f"- None above {CONFIDENT} confidence.")
        return
    errors = await confident.view(order_by="confidence DESC, filename", limit=10).copy()
    errors = await (await errors.join(await _class_names("label", "labelled_as"), on="label")).join(
        await _class_names("predicted", "predicted_as"), on="predicted"
    )
    print(
        await errors[["filename", "labelled_as", "predicted_as", "confidence"]]
        .rename({"labelled_as": "labelled as", "predicted_as": "predicted as"})
        .view(order_by="confidence DESC, filename")
        .markdown()
    )


@task
async def generate_report(train_sample: Object, vectors: Object, predictions: Object, train_per_class: int) -> None:
    """Print the run report as markdown."""
    test = predictions.view(where=f"role = '{ROLE_TEST}'")
    infer = predictions.view(where=f"role = '{ROLE_INFER}'")

    print("## EuroSAT Land-Cover Classification\n")
    print("### Run summary\n")
    print(f"- Training tiles: {await _count(train_sample):,} ({train_per_class} per class, train split)")
    print(f"- Test tiles: {await _count(test):,} (test split)")
    print(f"- Inferred tiles: {await _count(infer):,}")
    print(f"- Embedded tiles: {await _count(vectors):,} (each once)")
    print(f"- Model: {CLIP_MODEL} + logistic regression\n")

    await _test_section(test)
    await _inference_section(infer)
