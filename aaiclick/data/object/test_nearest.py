"""Tests for Object.nearest() — per-row k-nearest-neighbour search."""

import pytest

from aaiclick import create_object_from_value

QUESTIONS = {"q": ["q1", "q2"], "vec": [[1.0, 0.0], [0.0, 1.0]]}
DOCS = {"doc": ["a", "b", "c"], "vec": [[1.0, 0.1], [0.1, 1.0], [-1.0, 0.0]]}


async def _records(obj, order_by: str) -> list[dict]:
    rows = await obj.data(orient="records", order_by=order_by)
    return [{k: round(v, 4) if isinstance(v, float) else v for k, v in row.items()} for row in rows]


# req: object, nearest, result
async def test_nearest_result(ctx):
    questions = await create_object_from_value({**QUESTIONS, "lang": ["en", "de"]})
    docs = await create_object_from_value(DOCS)
    nn = await questions.nearest(docs, on="vec", k=2)
    assert list(nn.schema.columns) == ["q", "lang", "doc", "rank", "distance"]
    assert await _records(nn, "q, rank") == [
        {"q": "q1", "lang": "en", "doc": "a", "rank": 1, "distance": 0.005},
        {"q": "q1", "lang": "en", "doc": "b", "rank": 2, "distance": 0.9005},
        {"q": "q2", "lang": "de", "doc": "b", "rank": 1, "distance": 0.005},
        {"q": "q2", "lang": "de", "doc": "a", "rank": 2, "distance": 0.9005},
    ]


# req: object, nearest, reserved names
async def test_nearest_rank_column_collision_raises(ctx):
    questions = await create_object_from_value({**QUESTIONS, "rank": [1, 2]})
    with pytest.raises(ValueError, match="'rank' collides"):
        # self search suffixes every column, which must not hide the reserved name
        await questions.nearest(on="vec")
    ran = await create_object_from_value({"ran": [1, 2], "vec": QUESTIONS["vec"]})
    with pytest.raises(ValueError, match="'rank' collides"):
        await ran.nearest(on="vec", suffixes=("k", "_r"))


# req: object, nearest, metric, cosine
# req: object, nearest, metric, l2
@pytest.mark.parametrize(
    "metric, expected",
    [
        # (3, 4) and (6, 8) point the same way but sit 5 apart
        pytest.param("cosine", 0.0, id="cosine"),
        pytest.param("l2", 5.0, id="l2"),
    ],
)
async def test_nearest_metrics(ctx, metric, expected):
    query = await create_object_from_value({"q": ["q"], "vec": [[3.0, 4.0]]})
    other = await create_object_from_value({"doc": ["d"], "vec": [[6.0, 8.0]]})
    nn = await query.nearest(other, on="vec", k=1, metric=metric)
    assert (await _records(nn, "rank"))[0]["distance"] == expected


# req: object, nearest, ties
async def test_nearest_ties_keep_smallest_other_values(ctx):
    query = await create_object_from_value({"q": ["q"], "vec": [[1.0, 0.0]]})
    other = await create_object_from_value({"doc": ["z", "b", "y", "a"], "vec": [[1.0, 0.0]] * 4})
    nn = await query.nearest(other, on="vec", k=2)
    assert [r["doc"] for r in await _records(nn, "rank")] == ["a", "b"]


# req: object, nearest, skipped
async def test_nearest_skips_empty_and_zero_vectors(ctx):
    query = await create_object_from_value({"q": ["q1", "empty"], "vec": [[1.0, 0.0], []]})
    other = await create_object_from_value({"doc": ["a", "zero", "none"], "vec": [[1.0, 1.0], [0.0, 0.0], []]})
    nn = await query.nearest(other, on="vec", k=3)
    assert [(r["q"], r["doc"]) for r in await _records(nn, "q, rank")] == [("q1", "a")]


# req: object, nearest, fewer
async def test_nearest_k_larger_than_other(ctx):
    questions = await create_object_from_value(QUESTIONS)
    docs = await create_object_from_value(DOCS)
    nn = await questions.nearest(docs, on="vec", k=10)
    assert [r["rank"] for r in await _records(nn, "q, rank")] == [1, 2, 3, 1, 2, 3]


# req: object, nearest, self search, own row
async def test_nearest_self_search_skips_own_row(ctx):
    movies = await create_object_from_value(
        {"title": ["A", "A2", "B", "C"], "vec": [[1.0, 0.0], [1.0, 0.0], [0.9, 0.1], [0.0, 1.0]]}
    )
    nn = await movies.nearest(on="vec", k=1)
    # A and A2 are identical rows: each still finds the other at distance 0
    assert [(r["title_l"], r["title_r"], r["distance"]) for r in await _records(nn, "title_l")] == [
        ("A", "A2", 0.0),
        ("A2", "A", 0.0),
        ("B", "A", 0.0061),
        ("C", "B", 0.8896),
    ]


# req: object, nearest, self search, limited view
async def test_nearest_self_search_on_limited_view(ctx):
    movies = await create_object_from_value({"title": ["A", "B", "C"], "vec": [[1.0, 0.0], [0.9, 0.1], [0.0, 1.0]]})
    nn = await movies.view(order_by="title", limit=2).nearest(on="vec", k=5)
    assert [(r["title_l"], r["title_r"]) for r in await _records(nn, "title_l")] == [("A", "B"), ("B", "A")]


# req: object, nearest, self search, explicit
async def test_nearest_explicit_same_object_finds_itself(ctx):
    movies = await create_object_from_value({"title": ["A", "B"], "vec": [[1.0, 0.0], [0.0, 1.0]]})
    nn = await movies.nearest(movies, on="vec", k=1, suffixes=True)
    assert [(r["title_l"], r["title_r"]) for r in await _records(nn, "title_l")] == [("A", "A"), ("B", "B")]


# req: object, nearest, arguments, columns
@pytest.mark.parametrize(
    "query, match",
    [
        pytest.param({"vec": [[1.0, 0.0]]}, "needs a column besides", id="vector-only-query"),
        pytest.param({"__n": ["x"], "vec": [[1.0, 0.0]]}, "start with '__'", id="internal-name"),
    ],
)
async def test_nearest_query_column_errors(ctx, query, match):
    docs = await create_object_from_value(DOCS)
    with pytest.raises(ValueError, match=match):
        await (await create_object_from_value(query)).nearest(docs, on="vec")


# req: object, nearest, view
async def test_nearest_view_narrows_candidates(ctx):
    """A View's where on ``other`` restricts the candidates."""
    questions = await create_object_from_value(QUESTIONS)
    docs = await create_object_from_value(DOCS)
    nn = await questions.nearest(docs.where("doc != 'a'"), on="vec", k=1)
    assert [(r["q"], r["doc"]) for r in await _records(nn, "q")] == [("q1", "b"), ("q2", "b")]


# req: object, nearest, arguments, on
# req: object, nearest, arguments, k
# req: object, nearest, arguments, metric
@pytest.mark.parametrize(
    "kwargs, match",
    [
        pytest.param({"on": "missing"}, "not found", id="missing-column"),
        pytest.param({"on": "doc"}, "must be Array", id="not-a-vector"),
        pytest.param({"on": "vec", "k": 0}, "k must be", id="k-zero"),
        pytest.param({"on": "vec", "k": 10**8}, "k must be", id="k-too-large"),
        pytest.param({"on": "vec", "k": True}, "k must be", id="k-bool"),
        pytest.param({"on": "vec", "metric": "dot"}, "unknown metric", id="unknown-metric"),
    ],
)
async def test_nearest_argument_errors(ctx, kwargs, match):
    questions = await create_object_from_value({**QUESTIONS, "doc": ["x", "y"]})
    docs = await create_object_from_value(DOCS)
    with pytest.raises(ValueError, match=match):
        await questions.nearest(docs, suffixes=True, **kwargs)
