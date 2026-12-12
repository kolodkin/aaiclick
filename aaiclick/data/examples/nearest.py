"""
Nearest-neighbour example for aaiclick.

Demonstrates per-row k-nearest-neighbour search over embedding columns:
- Retrieval: the 2 closest documents for each question
- Classification: label new items by a vote of their 3 nearest labelled examples
- Self search: the most similar other movie for each movie
- Distance columns: distance between two vectors in a row, or to one constant vector
"""

import asyncio

from aaiclick import ORIENT_RECORDS, create_object_from_value
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def example():
    section("Example 1: Retrieval — 2 closest documents per question")

    questions = await create_object_from_value({"question": ["q-sport", "q-food"], "vec": [[0.9, 0.1], [0.1, 0.9]]})
    docs = await create_object_from_value(
        {
            "doc": ["football", "tennis", "pasta", "sushi"],
            "vec": [[1.0, 0.0], [0.8, 0.3], [0.2, 1.0], [0.0, 1.0]],
        }
    )
    hits = await questions.nearest(docs, on="vec", k=2)
    rows = await hits.data(orient=ORIENT_RECORDS, order_by="question, rank")
    print(
        f"Hits: {[(r['question'], r['rank'], r['doc']) for r in rows]}"
    )  # → [('q-food', 1, 'pasta'), ('q-food', 2, 'sushi'), ('q-sport', 1, 'football'), ('q-sport', 2, 'tennis')]

    section("Example 2: Classification — vote of the 3 nearest labelled examples")

    labelled = await create_object_from_value(
        {
            "label": ["cat", "cat", "cat", "dog", "dog", "dog"],
            "vec": [[1.0, 0.0], [0.9, 0.2], [0.8, 0.1], [0.0, 1.0], [0.2, 0.9], [0.1, 0.8]],
        }
    )
    new = await create_object_from_value({"item": ["x", "y"], "vec": [[0.95, 0.1], [0.3, 0.7]]})
    neighbours = await new.nearest(labelled, on="vec", k=3)
    votes = await neighbours.group_by("item", "label").count()
    rows = await votes.data(orient=ORIENT_RECORDS, order_by="item, label")
    print(f"Votes: {[(r['item'], r['label'], r['_count']) for r in rows]}")  # → [('x', 'cat', 3), ('y', 'dog', 3)]

    section("Example 3: Self search — most similar other movie")

    movies = await create_object_from_value(
        {"title": ["Alien", "Aliens", "Notting Hill"], "vec": [[1.0, 0.1], [0.9, 0.2], [0.1, 1.0]]}
    )
    similar = await movies.nearest(on="vec", k=1)
    rows = await similar.data(orient=ORIENT_RECORDS, order_by="title_l")
    print(
        f"Similar: {[(r['title_l'], r['title_r']) for r in rows]}"
    )  # → [('Alien', 'Aliens'), ('Aliens', 'Alien'), ('Notting Hill', 'Aliens')]

    section("Example 4: L2 metric and distance columns")

    points = await create_object_from_value({"name": ["p"], "vec": [[0.0, 0.0]]})
    places = await create_object_from_value({"place": ["near", "far"], "vec": [[3.0, 4.0], [6.0, 8.0]]})
    closest = await points.nearest(places, on="vec", k=1, metric="l2")
    print(
        f"Closest: {await closest.data(orient=ORIENT_RECORDS)}"
    )  # → [{'name': 'p', 'place': 'near', 'rank': 1, 'distance': 5.0}]

    to_origin = places.with_l2_distance("vec", [0.0, 0.0])
    print(f"To origin: {(await to_origin.data())['vec_l2']}")  # → [5.0, 10.0]


async def amain():
    async with object_context():
        await example()


if __name__ == "__main__":
    asyncio.run(amain())
