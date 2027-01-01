"""The data examples print what their ``# →`` comments say.

Each ``print(...)  # → <expected>`` line in an example is an acceptance
check: the printed text must contain ``<expected>`` as a whole value
(not inside a longer number or word). ``...`` in the
expected text matches anything (ids, table names, timings, a row order that
is undefined).
"""

import ast
import importlib.util
import re
import sys
from pathlib import Path
from types import ModuleType

import pytest

from aaiclick.data.examples import (
    aggregation_table,
    array_operators,
    basic_join,
    basic_operators,
    data_manipulation,
    dict_selectors,
    explode,
    group_by,
    isin,
    nearest,
    nested_arrays,
    nullable,
    operator_rules,
    order_by,
    run_all,
    statistics_ops,
    transforms,
    views,
)

ARROW = "# →"


def expected_outputs(path: Path) -> dict[int, str]:
    """Map each commented ``print(`` call's first line to its expected text."""
    source = path.read_text()
    lines = source.splitlines()
    out: dict[int, str] = {}
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "print":
            for line in lines[node.lineno - 1 : node.end_lineno]:
                if ARROW in line:
                    out[node.lineno] = line.rsplit(ARROW, 1)[1].strip()
    return out


async def run_and_capture(module: ModuleType) -> dict[int, str]:
    """Run ``module.amain()``; return the last text each line of the module printed."""
    printed: dict[int, str] = {}
    source = module.__file__

    def record(*args: object, sep: str = " ", **_: object) -> None:
        frame = sys._getframe(1)
        if frame.f_code.co_filename == source:
            printed[frame.f_lineno] = sep.join(str(a) for a in args)

    vars(module)["print"] = record  # module globals shadow the builtin
    try:
        await module.amain()
    finally:
        del vars(module)["print"]
    return printed


def _matches(text: str, expected: str) -> bool:
    pattern = ".*".join(re.escape(part) for part in expected.split("..."))
    # the value stands alone: "1" must not match inside "10", "5.5" inside "5.55"
    return re.search(rf"(?<![\w.]){pattern}(?![\w.])", text, re.S) is not None


async def check_example(module: ModuleType) -> list[str]:
    """Mismatches between an example's ``# →`` comments and what it prints."""
    expected = expected_outputs(Path(module.__file__))
    printed = await run_and_capture(module)
    problems = []
    for lineno, want in sorted(expected.items()):
        if lineno not in printed:
            problems.append(f"line {lineno}: never printed (expected {want!r})")
        elif not _matches(printed[lineno], want):
            problems.append(f"line {lineno}: printed {printed[lineno].rstrip()!r}, expected {want!r}")
    return problems


def _load(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("comment", "expected"),
    [
        pytest.param("# → 3", 1, id="wrong-comment"),
        pytest.param("# → 12", 0, id="right-comment"),
        pytest.param("# → ...", 0, id="wildcard"),
        pytest.param("# → 1", 1, id="value-prefix-is-not-a-match"),
        pytest.param("# → 2.0", 1, id="value-is-not-a-substring"),
    ],
)
async def test_check_example_reports_a_wrong_comment(tmp_path, comment, expected):
    src = tmp_path / "fake_example.py"
    src.write_text(f"async def amain():\n    print('total:', 12, 2.05)  {comment}\n")
    assert len(await check_example(_load(src))) == expected


# req: object, operators, arithmetic
# req: object, operators, comparison
# req: object, operators, bitwise
# req: object, operators, scalar right
async def test_basic_operators_example(ctx):
    assert await check_example(basic_operators) == []


# req: object, operators, one column
# req: object, operators, one column, several
# req: object, order, same rows
# req: object, broadcast, right
# req: object, broadcast, left
# req: object, broadcast, view
async def test_operator_rules_example(ctx):
    assert await check_example(operator_rules) == []


# req: object, operators, arithmetic
# req: object, aggregation, sum
async def test_array_operators_example(ctx):
    assert await check_example(array_operators) == []


# req: object, transforms, year
# req: object, transforms, lower
async def test_transforms_example(ctx):
    assert await check_example(transforms) == []


# req: object, aggregation, std
# req: object, aggregation, var
# req: object, aggregation, quantile
async def test_statistics_ops_example(ctx):
    assert await check_example(statistics_ops) == []


# req: object, group by, sum
async def test_group_by_example(ctx):
    assert await check_example(group_by) == []


# req: object, group by, agg
async def test_aggregation_table_example(ctx):
    assert await check_example(aggregation_table) == []


# req: object, view, where, first
# req: object, view, where, and
async def test_views_example(ctx):
    assert await check_example(views) == []


# req: object, view, select, one
# req: object, view, select, many
async def test_dict_selectors_example(ctx):
    assert await check_example(dict_selectors) == []


# req: object, copy, array
# req: object, concat, source, object
# req: object, insert, source, object
async def test_data_manipulation_example(ctx):
    assert await check_example(data_manipulation) == []


# req: object, view, explode, rows
async def test_explode_example(ctx):
    assert await check_example(explode) == []


# req: object, nested, round trip
async def test_nested_arrays_example(ctx):
    assert await check_example(nested_arrays) == []


# req: object, concat, nullable
async def test_nullable_example(ctx):
    assert await check_example(nullable) == []


# req: object, join, how, inner
async def test_basic_join_example(ctx):
    assert await check_example(basic_join) == []


# req: object, nearest, result
# req: object, nearest, self search, own row
async def test_nearest_example(ctx):
    assert await check_example(nearest) == []


# req: object, isin, object
async def test_isin_example(ctx):
    assert await check_example(isin) == []


# req: object, order, order by
async def test_order_by_example(ctx):
    assert await check_example(order_by) == []


def test_every_run_all_example_is_checked():
    tested = {
        name.removeprefix("test_").removesuffix("_example")
        for name in globals()
        if name.startswith("test_") and name.endswith("_example")
    }
    listed = {func.__module__.rsplit(".", 1)[1] for _, func in run_all.EXAMPLES}
    assert listed == tested
